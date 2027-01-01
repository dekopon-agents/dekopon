async fn host_stub_broker(
    directory: &Path,
    responses: Vec<ResponseEnvelope>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<RequestEnvelope>) {
    stub_with_host_actions(
        directory,
        responses
            .into_iter()
            .map(|response| (response, vec![]))
            .collect(),
        FIXTURE_WAKE_ACTIONS,
    )
    .await
}

use super::*;
use crate::{
    pr_subscription::{FinishedRun, News, PullRequestReport, RunAttempt},
    wake::{Anchor, WakeStore},
};
use dekopon_agent::wake::{
    CancelledWake, Subscribed, SubscriptionSummary, WakeRefusal, WakeRegistrar as _,
};
use dekopon_core::github::{GitRefName, PullRequestRef, WorkflowFile};
use std::time::SystemTime;

pub(super) fn subscription_anchor() -> Anchor {
    Anchor::from_inbound(&owned_slack_message("review", false), &journal_route())
        .unwrap()
        .as_space()
        .unwrap()
}

pub(super) fn subscription_target(repo: &str, number: u64) -> PullRequestRef {
    PullRequestRef {
        repository: dekopon_core::github::RepoFullName::new(repo).unwrap(),
        number: number.try_into().unwrap(),
    }
}

pub(super) const FOLLOWED: Duration = Duration::from_secs(14 * 24 * 60 * 60);

pub(super) fn request(
    target: PullRequestRef,
    note: String,
) -> dekopon_agent::wake::SubscriptionRequest {
    dekopon_agent::wake::SubscriptionRequest {
        comments: false,
        links: vec![dekopon_core::github::GithubLink::Pull(target)],
        conclusions: vec![],
        branches: vec![],
        script: None,
        note,
        consent: dekopon_agent::wake::WatchConsent::Requested,
    }
}

pub(super) fn follow(store: &WakeStore, anchor: Anchor, now: SystemTime) -> SubscriptionSummary {
    let target = subscription_target("acme/widget", 17);
    match store
        .subscribe(
            anchor,
            request(target, "say how it went".into()),
            now,
            FOLLOWED,
        )
        .unwrap()
    {
        Subscribed::New(summary) => summary,
        Subscribed::Again { .. } => panic!("already followed"),
    }
}

pub(super) fn report(news: News) -> PullRequestReport {
    let PullRequestRef { repository, number } = subscription_target("acme/widget", 17);
    PullRequestReport {
        local: None,
        repository,
        numbers: vec![number],
        news,
    }
}

pub(super) fn finished(id: u64, attempt: i64) -> PullRequestReport {
    report(News::RunFinished(FinishedRun {
        run: RunAttempt {
            id: id.try_into().unwrap(),
            attempt,
        },
        workflow: "ci.yml".into(),
        number: i64::try_from(id).unwrap(),
        conclusion: dekopon_core::github::GithubWord::new("failure").unwrap(),
        commit: dekopon_core::github::Sha::new(&"a".repeat(40)).unwrap(),
    }))
}

fn only(due: crate::wake::store::Due) -> crate::wake::Delivery {
    let mut fired = due.fired;
    assert_eq!(fired.len(), 1);
    fired.pop().unwrap()
}

fn begun(
    store: &WakeStore,
    delivery: crate::wake::Delivery,
) -> (String, crate::wake::DeliveryTicket) {
    let message = delivery.fired.into_inbound();
    let MessageId::Wake { id, turn, .. } = &message.message_id else {
        panic!("a wake")
    };
    let text = store.start_news(*id, turn).unwrap().text;
    (text, delivery.ticket)
}

const HANDLED: crate::wake::DeliveryDisposition = crate::wake::DeliveryDisposition::Handled;
const ENDED: &str = "[gateway: This watch has ended. Nothing more about it will wake you here.]";

#[test]
fn the_sixty_fifth_subscription_is_refused_per_agent_across_channels() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let anchor = subscription_anchor();
    let now = SystemTime::now();
    let ask = |anchor: Anchor, number| {
        store.subscribe(
            anchor,
            request(subscription_target("acme/widget", number), "note".into()),
            now,
            FOLLOWED,
        )
    };
    for number in 1..=64 {
        let mut message = owned_slack_message("review", false);
        message.conversation.id = if number % 2 == 0 { "cfirst" } else { "csecond" }.into();
        message.reply = ReplyTarget::Slack {
            channel: message.conversation.id.clone(),
            thread_ts: message.conversation.thread.clone(),
        };
        let channel = Anchor::from_inbound(&message, &journal_route_for(anchor.agent()))
            .unwrap()
            .as_space()
            .unwrap();
        ask(channel, number).unwrap();
    }
    assert_eq!(
        ask(anchor.clone(), 65),
        Err(WakeRefusal::SubscriptionsFull { maximum: 64 })
    );
    assert_eq!(wakes::stored_wakes(&store).len(), 64);
}

#[test]
fn following_the_same_pull_request_again_renews_it_and_hands_back_the_old_note() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let first = follow(&store, subscription_anchor(), now);
    let later = now + Duration::from_secs(60);
    let target = subscription_target("acme/widget", 17);
    let again = store
        .subscribe(
            subscription_anchor(),
            request(target, "new note".into()),
            later,
            FOLLOWED,
        )
        .unwrap();
    assert_eq!(
        again,
        Subscribed::Again {
            now: SubscriptionSummary {
                note: "new note".into(),
                expires_in: FOLLOWED,
                ..first.clone()
            },
            previous_note: first.note,
        }
    );
    assert_eq!(wakes::stored_wakes(&store).len(), 1);
}

#[test]
fn a_follow_whose_time_runs_out_gets_one_last_turn_that_says_so() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let anchor = subscription_anchor();
    let now = SystemTime::now() - FOLLOWED;
    follow(&store, anchor.clone(), now);
    let ended = now + FOLLOWED;
    assert!(
        store
            .list_subscriptions(&anchor, Some(&anchor), ended)
            .is_empty()
    );
    assert!(!store.follows(&finished(1, 1), ended));
    let (text, ticket) = begun(&store, only(store.take_due(ended).unwrap()));
    assert!(text.contains("say how it went"), "{text}");
    assert!(text.contains("Time ran out"), "{text}");
    ticket.settle(HANDLED).unwrap();
    assert!(wakes::stored_wakes(&store).is_empty());
    assert!(store.next_at().is_none());
    assert_eq!(recorded(&capture, "expired"), 1);
}

fn recorded(capture: &dekopon_test_support::CaptureLayer, operation: &str) -> usize {
    capture
        .events_where(
            "dekopon_gatewayd::wake::store",
            &[("subscription.operation", operation)],
        )
        .len()
}

#[test]
fn a_closed_pull_request_gets_one_last_turn_with_the_runs_still_untold() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    store
        .hear(&report(News::Closed { merged: true }), now)
        .unwrap();
    assert!(!store.follows(&finished(2, 1), now));
    let (text, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    assert!(text.contains("ci.yml #1 finished: failure"), "{text}");
    assert!(text.contains("It was merged"), "{text}");
    assert!(text.ends_with(ENDED), "{text}");
    ticket.settle(HANDLED).unwrap();
    assert!(wakes::stored_wakes(&store).is_empty());
    assert_eq!(recorded(&capture, "closed"), 1);
    assert_eq!(recorded(&capture, "expired"), 0);
}

#[test]
fn runs_heard_during_a_turn_share_the_next_one() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    let (first, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    for id in [2, 3] {
        store.hear(&finished(id, 1), now).unwrap();
    }
    assert!(store.take_due(now).unwrap().fired.is_empty());
    ticket.settle(HANDLED).unwrap();
    let (second, ticket) = begun(&store, only(store.take_due(SystemTime::now()).unwrap()));
    assert!(
        first.contains("#1 finished") && !first.contains("#2"),
        "{first}"
    );
    assert!(
        first.ends_with(
            "[gateway: The watch continues. Use wake subscriptions to see the remaining links.]"
        ),
        "{first}"
    );
    assert!(
        second.contains("#2 finished") && second.contains("#3 finished"),
        "{second}"
    );
    assert!(!second.contains("#1 finished"), "{second}");
    ticket.settle(HANDLED).unwrap();
    assert!(store.take_due(SystemTime::now()).unwrap().fired.is_empty());
    assert_eq!(wakes::stored_wakes(&store).len(), 1);
}

#[test]
fn overflow_counts_only_waiting_runs_and_keeps_a_closing() {
    for close in [false, true] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = SystemTime::now();
        follow(&store, subscription_anchor(), now);
        store.hear(&finished(1, 1), now).unwrap();
        let delivery = only(store.take_due(now).unwrap());
        let message = delivery.fired.into_inbound();
        let admission =
            crate::wake::store::NewsAdmission::for_message(&store, &message, Default::default())
                .unwrap();
        let MessageId::Wake { turn, .. } = message.message_id else {
            panic!("a wake")
        };
        assert!(turn.starts());
        if !close {
            admission.admit(&[]).unwrap();
        }
        for id in 2..=41 {
            store.hear(&finished(id, 1), now).unwrap();
            let row = &wakes::stored_wakes(&store)[0];
            assert!(row["kind"]["news"].as_array().unwrap().len() <= 32);
            assert!(store.take_due(now).unwrap().fired.is_empty());
        }
        if close {
            store
                .hear(&report(News::Closed { merged: true }), now)
                .unwrap();
        }
        admission.admit(&[]).unwrap();
        delivery.ticket.settle(HANDLED).unwrap();
        let next = only(store.take_due(SystemTime::now()).unwrap());
        assert!(wakes::stored_wakes(&store)[0].get("pending").is_some());
        let (text, ticket) = begun(&store, next);
        let omitted = 8 + usize::from(close);
        assert!(
            text.contains(&format!("{omitted} earlier events omitted")),
            "{text}"
        );
        assert_eq!(text.matches(" finished:").count(), 40 - omitted);
        for id in 2..=41 {
            assert_eq!(text.contains(&format!("#{id} finished")), id > omitted + 1);
        }
        assert_eq!(text.contains("It was merged"), close);
        ticket.settle(HANDLED).unwrap();
        assert_eq!(wakes::stored_wakes(&store).is_empty(), close);
    }
}

#[test]
fn only_the_last_256_run_attempts_are_remembered_across_restart() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    for id in 1..=257 {
        store.hear(&finished(id, 1), now).unwrap();
    }
    let (_, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    ticket.settle(HANDLED).unwrap();
    let bounds = store.bounds();
    drop(store);
    let store = wakes::restored_wakes(directory.path(), bounds);
    assert!(store.follows(&finished(1, 1), now));
    assert!(store.follows(&finished(2, 2), now));
    for id in 2..=257 {
        assert!(!store.follows(&finished(id, 1), now));
    }
}

#[test]
fn a_run_heard_while_a_turn_waits_in_line_joins_that_turn() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    let waiting = only(store.take_due(now).unwrap());
    store.hear(&finished(2, 1), now).unwrap();
    let (text, ticket) = begun(&store, waiting);
    assert!(
        text.contains("#1 finished") && text.contains("#2 finished"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    assert!(store.take_due(SystemTime::now()).unwrap().fired.is_empty());
}

#[test]
fn a_turn_that_could_not_run_is_offered_again_with_what_came_in_since() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    let (_, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    store.hear(&finished(2, 1), now).unwrap();
    ticket
        .settle(crate::wake::DeliveryDisposition::Rejected)
        .unwrap();
    let again = store.next_at().unwrap();
    let (text, ticket) = begun(&store, only(store.take_due(again).unwrap()));
    assert!(
        text.contains("#1 finished") && text.contains("#2 finished"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    assert!(store.take_due(SystemTime::now()).unwrap().fired.is_empty());
}

#[test]
fn a_repeated_run_is_heard_once_and_a_new_attempt_again_even_after_a_restart() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    let (_, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    ticket.settle(HANDLED).unwrap();
    let bounds = store.bounds();
    drop(store);
    let store = wakes::restored_wakes(directory.path(), bounds);
    assert!(!store.follows(&finished(1, 1), now));
    assert!(store.follows(&finished(1, 2), now));
}

pub(super) fn comment(id: u64, login: &str) -> PullRequestReport {
    use crate::pr_subscription::{Comment, CommentKey, Writer};
    report(News::Comment(Box::new(Comment {
        key: CommentKey {
            kind: dekopon_core::github::CommentKind::Issue,
            repository_id: 123_u64.try_into().unwrap(),
            comment_id: id.try_into().unwrap(),
        },
        writer: Writer {
            subject: dekopon_core::AttestedSubject::github_user(login, id).unwrap(),
            principal: login.parse().unwrap(),
            target: subscription_target("acme/widget", 17),
        },
        body: format!("question-{id}"),
    })))
}

#[test]
fn the_watch_remembers_comment_ids_per_repository_in_the_run_window() {
    use crate::pr_subscription::Subscription;
    let watch = request(subscription_target("acme/widget", 17), "watch".into());
    let mut subscription = Subscription::new(watch.links, vec![], vec![], None);
    subscription.comments = true;
    subscription.hear(&comment(1, "alice"), 0);
    subscription.hear(&comment(2, "bob"), 0);
    for id in 1..=255 {
        subscription.hear(&finished(id, 1), id);
    }
    let saved = serde_json::to_string(&subscription).unwrap();
    let restored: Subscription = serde_json::from_str(&saved).unwrap();
    assert!(restored.hears(&comment(1, "alice")));
    assert!(!restored.hears(&comment(2, "renamed")));
    let mut moved = comment(2, "bob");
    if let News::Comment(comment) = &mut moved.news {
        comment.key.repository_id = 456_u64.try_into().unwrap();
    }
    assert!(restored.hears(&moved));
}

#[test]
fn discussion_and_issue_comments_with_the_same_id_are_distinct_after_restart() {
    use crate::pr_subscription::Subscription;
    use dekopon_core::github::{CommentKind, GithubLink};
    let target = subscription_target("acme/widget", 17);
    let issue = GithubLink::Issue(target.clone());
    let discussion = GithubLink::Discussion(target);
    let mut watch = Subscription::new(
        vec![issue.clone(), discussion.clone()],
        vec![],
        vec![],
        None,
    );
    watch.comments = true;
    let mut event = comment(1, "alice");
    assert_eq!(watch.hear(&event, 0), [issue]);
    let saved = serde_json::to_string(&watch).unwrap();
    let mut restored: Subscription = serde_json::from_str(&saved).unwrap();
    if let News::Comment(comment) = &mut event.news {
        comment.key.kind = CommentKind::Discussion;
    }
    assert!(restored.hears(&event));
    assert_eq!(restored.hear(&event, 1), [discussion]);
    assert!(!restored.hears(&event));
}

#[test]
fn comment_turns_settle_only_the_admitted_prefix_across_kills_and_a_retried_post() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let mut watch = request(subscription_target("acme/widget", 17), "watch note".into());
    watch.comments = true;
    store
        .subscribe(anchor.clone(), watch, now, FOLLOWED)
        .unwrap();
    store.hear(&comment(42, "alice"), now).unwrap();
    let delivery = only(store.take_due(now).unwrap());
    store.hear(&comment(43, "bob"), now).unwrap();
    store.hear(&finished(44, 1), now).unwrap();
    let message = delivery.fired.into_inbound();
    let (id, turn) = message.message_id.subscription_turn().unwrap();
    let words = store.start_news(id, turn).unwrap();
    assert_eq!(words.batch.writer().unwrap().principal.as_str(), "alice");
    assert!(words.text.contains("question-42"));
    assert!(!words.text.contains("question-43") && !words.text.contains("#44"));
    let killed = temporary();
    copy_wakes(directory.path(), killed.path());
    let before = wakes::restored_wakes(killed.path(), store.bounds());
    assert!(!before.follows(&comment(42, "renamed"), now));
    assert!(!before.follows(&comment(43, "bob"), now));
    let (text, _) = begun(
        &before,
        only(before.take_due(before.next_at().unwrap()).unwrap()),
    );
    assert_eq!(text, words.text);
    store
        .hear(&report(News::Closed { merged: true }), now)
        .unwrap();
    assert!(!store.follows(&comment(45, "carol"), now));
    crate::wake::store::NewsAdmission::for_message(&store, &message, Default::default())
        .unwrap()
        .admit(&[])
        .unwrap();
    let killed = temporary();
    copy_wakes(directory.path(), killed.path());
    let after = wakes::restored_wakes(killed.path(), store.bounds());
    let (text, ticket) = begun(
        &after,
        only(after.take_due(after.next_at().unwrap()).unwrap()),
    );
    assert!(text.contains("question-43") && !text.contains("question-42"));
    ticket.settle(HANDLED).unwrap();
    let (text, ticket) = begun(
        &after,
        only(after.take_due(after.next_at().unwrap()).unwrap()),
    );
    assert!(
        text.contains("#44 finished") && text.contains("merged") && !text.contains("question-")
    );
    ticket.settle(HANDLED).unwrap();
    assert!(after.next_at().is_none());
    delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Unposted("reply".into()))
        .unwrap();
    let killed = temporary();
    copy_wakes(directory.path(), killed.path());
    let retry = wakes::restored_wakes(killed.path(), store.bounds());
    let post = only(retry.take_due(retry.next_at().unwrap()).unwrap());
    let message = post.fired.into_inbound();
    assert_eq!(
        message
            .message_id
            .wake_origin()
            .unwrap()
            .batch()
            .unwrap()
            .writer()
            .unwrap()
            .principal
            .as_str(),
        "alice"
    );
    assert!(
        matches!(message.message_id.owed(),Some(crate::wake::Owed::Post(text)) if text=="reply")
    );
    post.ticket.settle(HANDLED).unwrap();
    let (text, _) = begun(
        &retry,
        only(retry.take_due(retry.next_at().unwrap()).unwrap()),
    );
    assert!(text.contains("question-43"));
}

#[test]
fn a_full_comment_queue_preserves_the_active_writer_and_renewal_stops_only_future_comments() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let watch = || request(subscription_target("acme/widget", 17), "watch note".into());
    store
        .subscribe(anchor.clone(), watch(), now, FOLLOWED)
        .unwrap();
    assert!(!store.follows(&comment(1, "alice"), now));
    let mut enabled = watch();
    enabled.comments = true;
    store
        .subscribe(anchor.clone(), enabled, now, FOLLOWED)
        .unwrap();
    store.hear(&comment(1, "alice"), now).unwrap();
    let (_, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    for id in 2..=34 {
        store.hear(&comment(id, "bob"), now).unwrap();
    }
    store.subscribe(anchor, watch(), now, FOLLOWED).unwrap();
    assert!(!store.follows(&comment(35, "bob"), now));
    ticket.settle(HANDLED).unwrap();
    for id in 4..=34 {
        let (text, ticket) = begun(&store, only(store.take_due(now).unwrap()));
        assert!(text.ends_with(&format!("question-{id}")), "{text}");
        ticket.settle(HANDLED).unwrap();
    }
    assert!(store.take_due(now).unwrap().fired.is_empty());
}

#[test]
fn restored_jobs_keep_the_comment_destination_and_numeric_owner_across_renames() {
    use dekopon_broker_protocol::{CommentOrigin, Trigger};
    use dekopon_core::AttestedSubject;
    let mut message = owned_slack_message("request", false);
    let origin = CommentOrigin {
        destination: message.subject.clone(),
        principal: "writer".parse().unwrap(),
        target: subscription_target("acme/widget", 17),
    };
    message.comment = Some(Box::new(origin.clone()));
    message.subject = AttestedSubject::github_user("old", 42).unwrap();
    let owner = crate::jobs::JobOwner::of(&message);
    let anchor = Anchor::for_job(&message, &journal_route()).unwrap();
    let saved = serde_json::to_string(&anchor.row()).unwrap();
    let restored = Anchor::restored(serde_json::from_str(&saved).unwrap()).unwrap();
    let claim = restored.claim(Trigger::Job);
    assert_eq!(claim.subjects, message.subject);
    assert_eq!(claim.comment.as_deref(), Some(&origin));
    assert_eq!(
        crate::jobs::JobOwner::from_claim(&claim),
        Some(owner.clone())
    );
    let mut job = restored.job_inbound(dekopon_process::JobId::new(1), "done".into(), None);
    assert_eq!(job.comment, message.comment);
    assert_eq!(job.reply, message.reply);
    job.subject = AttestedSubject::github_user("new", 42).unwrap();
    assert_eq!(crate::jobs::JobOwner::of(&job), owner);
    assert!(restored.same_thread(&Anchor::for_job(&job, &journal_route()).unwrap()));
    job.subject = AttestedSubject::github_user("old", 43).unwrap();
    assert_ne!(crate::jobs::JobOwner::of(&job), owner);
    job.subject = message.subject;
    job.comment.as_mut().unwrap().principal = "other".parse().unwrap();
    let rebound = Anchor::for_job(&job, &journal_route()).unwrap();
    assert!(!restored.same_thread(&rebound));
    let saved_owner = serde_json::to_string(&owner).unwrap();
    let helper = serde_json::from_str::<crate::jobs::JobOwner>(&saved_owner).unwrap();
    assert_eq!(helper, owner);
    assert_ne!(crate::jobs::JobOwner::of(&job), helper);
    assert_eq!(
        crate::jobs::JobOwner::from_claim(&rebound.claim(Trigger::Job)),
        Some(crate::jobs::JobOwner::of(&job))
    );
}

#[test]
fn removing_the_leading_comments_link_leaves_only_the_other_links_run_for_the_script() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let anchor = subscription_anchor();
    let now = SystemTime::now();
    let mut watch = request(subscription_target("acme/widget", 17), "note".into());
    watch
        .links
        .push("https://github.com/acme/widget/issues/18".parse().unwrap());
    watch.comments = true;
    watch.script = Some("echo only-runs".into());
    let Subscribed::New(summary) = store
        .subscribe(anchor.clone(), watch, now, FOLLOWED)
        .unwrap()
    else {
        panic!("new watch")
    };
    let mut question = comment(42, "alice");
    let other = subscription_target("acme/widget", 18);
    question.numbers = vec![other.number];
    if let News::Comment(comment) = &mut question.news {
        comment.writer.target = other;
    }
    store.hear(&question, now).unwrap();
    let mut due = store.take_due(now).unwrap();
    assert!(due.ticks.is_empty());
    let waiting = due.fired.pop().unwrap();
    store
        .cancel_subscription(&anchor, Some(&anchor), summary.id, Some(&summary.links[1]))
        .unwrap();
    assert!(!store.follows(&question, now));
    waiting.ticket.settle(HANDLED).unwrap();
    store.hear(&finished(44, 1), now).unwrap();
    let crate::wake::Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now)
    else {
        panic!("ready")
    };
    let (text, _) = begun(&store, *delivery);
    assert!(
        text.contains("only-runs")
            && text.contains("#44 finished")
            && !text.contains("question-42")
    );
}

fn copy_wakes(directory: &Path, killed: &Path) {
    fs::create_dir(killed.join("wakes")).unwrap();
    for file in fs::read_dir(directory.join("wakes")).unwrap() {
        let file = file.unwrap();
        fs::copy(file.path(), killed.join("wakes").join(file.file_name())).unwrap();
    }
}

#[test]
fn a_gateway_killed_after_saving_a_run_or_during_its_turn_tells_every_run_after_the_restart() {
    for killed_during_a_turn in [false, true] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = SystemTime::now();
        follow(&store, subscription_anchor(), now);
        store.hear(&finished(1, 1), now).unwrap();
        let _turn = killed_during_a_turn.then(|| begun(&store, only(store.take_due(now).unwrap())));
        store.hear(&finished(2, 1), now).unwrap();
        let killed = temporary();
        copy_wakes(directory.path(), killed.path());
        let store = wakes::restored_wakes(killed.path(), store.bounds());
        let due = store.next_at().unwrap();
        let (text, ticket) = begun(&store, only(store.take_due(due).unwrap()));
        assert!(
            text.contains("#1 finished") && text.contains("#2 finished"),
            "{text}"
        );
        ticket.settle(HANDLED).unwrap();
        assert!(store.take_due(SystemTime::now()).unwrap().fired.is_empty());
    }
}

#[test]
fn a_direct_messages_follow_is_the_persons_to_list_and_cancel() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let person = Anchor::from_inbound(&wakes::slack_message("follow"), &journal_route()).unwrap();
    let space = subscription_anchor();
    let id = follow(&store, person.clone(), now).id;
    let bounds = store.bounds();
    drop(store);
    let store = wakes::restored_wakes(directory.path(), bounds);
    assert_eq!(store.list_subscriptions(&person, None, now).len(), 1);
    assert_eq!(
        store.cancel_subscription(&space, Some(&space), id, None),
        Err(WakeRefusal::NotFound)
    );
    assert_eq!(
        store.cancel_for(&person, None, id),
        Err(WakeRefusal::NotFound)
    );
    assert_eq!(
        store.cancel_subscription(&person, None, id, None),
        Ok(CancelledWake::BeforeItsTurn)
    );
    assert!(wakes::stored_wakes(&store).is_empty());
}

pub(super) fn two_pulls(store: &WakeStore, anchor: Anchor, now: SystemTime) -> SubscriptionSummary {
    let mut watch = request(
        subscription_target("acme/widget", 17),
        "say how it went".into(),
    );
    watch
        .links
        .push("https://github.com/acme/other/pull/17".parse().unwrap());
    let Subscribed::New(summary) = store.subscribe(anchor, watch, now, FOLLOWED).unwrap() else {
        panic!("new watch")
    };
    summary
}

#[test]
fn a_closing_is_recorded_for_the_matched_link_even_if_the_last_live_link_is_removed() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let anchor = subscription_anchor();
    let now = SystemTime::now();
    let summary = two_pulls(&store, anchor.clone(), now);
    store
        .hear(&report(News::Closed { merged: true }), now)
        .unwrap();
    store
        .cancel_subscription(&anchor, Some(&anchor), summary.id, Some(&summary.links[1]))
        .unwrap();
    let (_, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    ticket.settle(HANDLED).unwrap();
    for operation in ["fired", "closed"] {
        let events = capture.events_where(
            "dekopon_gatewayd::wake::store",
            &[("subscription.operation", operation)],
        );
        assert_eq!(events.len(), 1, "{operation}");
        assert_eq!(
            events[0].field("github.link"),
            Some(summary.links[0].to_string().as_str()),
            "{operation}"
        );
    }
}

#[test]
fn an_expired_watch_with_a_pending_post_can_be_found_and_cancelled_after_restart() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let summary = two_pulls(&store, anchor.clone(), now - FOLLOWED);
    let delivery = only(store.take_due(now).unwrap());
    let message = delivery.fired.into_inbound();
    let admission =
        crate::wake::store::NewsAdmission::for_message(&store, &message, Default::default())
            .unwrap();
    assert!(message.message_id.starts_its_turn());
    admission.admit(&[]).unwrap();
    delivery
        .ticket
        .settle(crate::wake::DeliveryDisposition::Unposted(
            "undelivered".into(),
        ))
        .unwrap();
    let bounds = store.bounds();
    drop(admission);
    drop(store);
    let restored = wakes::restored_wakes(directory.path(), bounds);
    let listed = restored.list_subscriptions(&anchor, Some(&anchor), now);
    assert_eq!(listed.len(), 1);
    assert!(listed[0].links.is_empty());
    assert_eq!(listed[0].queued, summary.links);
    restored
        .cancel_subscription(&anchor, Some(&anchor), listed[0].id, None)
        .unwrap();
    assert!(wakes::stored_wakes(&restored).is_empty());
}

fn admit_two_pulls(
    store: &Arc<WakeStore>,
    summary: &SubscriptionSummary,
    now: SystemTime,
    decision: dekopon_shell::HostActionAnswer,
) -> crate::wake::DeliveryTicket {
    use dekopon_shell::HostActionAnswer;
    let delivery = only(store.take_due(now).unwrap());
    let mut message = delivery.fired.into_inbound();
    assert!(message.message_id.starts_its_turn());
    let MessageId::Wake {
        origin: crate::wake::WakeOrigin::Subscription(batch),
        ..
    } = &mut message.message_id
    else {
        panic!("expected a watch")
    };
    assert_eq!(
        batch.authorize(|link| {
            if link == &summary.links[1] {
                decision.clone()
            } else {
                HostActionAnswer::Allowed
            }
        }),
        HostActionAnswer::Allowed
    );
    crate::wake::store::NewsAdmission::for_message(store, &message, Default::default())
        .unwrap()
        .admit(&[])
        .unwrap();
    delivery.ticket
}

#[test]
fn removing_the_only_admitted_link_withdraws_the_post_after_expiry() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let summary = two_pulls(&store, anchor.clone(), now - FOLLOWED);
    admit_two_pulls(
        &store,
        &summary,
        now,
        dekopon_shell::HostActionAnswer::Denied,
    )
    .settle(crate::wake::DeliveryDisposition::Unposted(
        "undelivered".into(),
    ))
    .unwrap();
    store
        .cancel_subscription(&anchor, Some(&anchor), summary.id, Some(&summary.links[0]))
        .unwrap();
    assert!(store.next_at().is_none());
    assert!(wakes::stored_wakes(&store).is_empty());
}

#[test]
fn a_refused_post_rechecks_only_admitted_links_that_survived_cancellation() {
    use dekopon_shell::HostActionAnswer;
    for (removed, decision) in [
        (Some(1), HostActionAnswer::Allowed),
        (Some(0), HostActionAnswer::Denied),
        (None, HostActionAnswer::Allowed),
    ] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = SystemTime::now();
        let anchor = subscription_anchor();
        let summary = two_pulls(&store, anchor.clone(), now);
        let mut other = finished(1, 1);
        other.repository = subscription_target("acme/other", 17).repository;
        store.hear(&other, now).unwrap();
        store
            .hear(&report(News::Closed { merged: true }), now)
            .unwrap();
        let ticket = admit_two_pulls(&store, &summary, now, decision);
        store
            .cancel_subscription(
                &anchor,
                Some(&anchor),
                summary.id,
                removed.map(|i| &summary.links[i]),
            )
            .unwrap();
        ticket
            .settle(crate::wake::DeliveryDisposition::Unposted(
                "undelivered".into(),
            ))
            .unwrap();
        let bounds = store.bounds();
        drop(store);
        let restored = wakes::restored_wakes(directory.path(), bounds);
        match removed {
            Some(1) => {
                let retry = only(restored.take_due(restored.next_at().unwrap()).unwrap());
                let mut message = retry.fired.into_inbound();
                let MessageId::Wake {
                    origin: crate::wake::WakeOrigin::Subscription(batch),
                    owed: crate::store::Owed::Post(_),
                    ..
                } = &mut message.message_id
                else {
                    panic!("expected the refused post")
                };
                let mut checked = Vec::new();
                let answer = batch.authorize(|link| {
                    checked.push(link.clone());
                    HostActionAnswer::Denied
                });
                assert_eq!(checked, summary.links[..1]);
                assert_eq!(answer, HostActionAnswer::Denied);
                retry.ticket.settle(HANDLED).unwrap();
                assert!(wakes::stored_wakes(&restored).is_empty());
            }
            Some(_) => {
                let listed = restored.list_subscriptions(&anchor, Some(&anchor), now);
                assert_eq!(listed[0].links, summary.links[1..]);
                assert!(listed[0].queued.is_empty());
                assert!(wakes::stored_wakes(&restored)[0].get("pending").is_none());
            }
            None => assert!(wakes::stored_wakes(&restored).is_empty()),
        }
    }
}

#[test]
fn queued_news_from_another_pull_prevents_a_single_target_rollback() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let summary = two_pulls(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    store
        .hear(&report(News::Closed { merged: true }), now)
        .unwrap();
    let target = &wakes::stored_wakes(&store)[0]["kind"]["target"];
    assert_eq!(target, &json!([summary.links[1]]));
    assert!(serde_json::from_value::<PullRequestRef>(target.clone()).is_err());

    let bounds = store.bounds();
    drop(store);
    let restored = wakes::restored_wakes(directory.path(), bounds);
    let anchor = subscription_anchor();
    let listed = restored.list_subscriptions(&anchor, Some(&anchor), now);
    assert_eq!(listed[0].links, summary.links[1..]);
    assert_eq!(listed[0].queued, summary.links[..1]);
    assert!(
        listed[0]
            .to_string()
            .contains("\nqueued for ended links: https://github.com/acme/widget/pull/17\n")
    );
    let (text, ticket) = begun(
        &restored,
        only(restored.take_due(restored.next_at().unwrap()).unwrap()),
    );
    assert!(
        text.contains("#1 finished") && text.contains("It was merged"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    assert_eq!(
        wakes::stored_wakes(&restored)[0]["kind"]["target"],
        json!({"repository":"acme/other","number":17})
    );
}

#[test]
fn cancelling_either_closed_pull_keeps_the_other_closing_across_restart() {
    for removed in [1, 0] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let anchor = subscription_anchor();
        let now = SystemTime::now();
        let summary = two_pulls(&store, subscription_anchor(), now);
        let mut closing = report(News::Closed { merged: true });
        store.hear(&closing, now).unwrap();
        let waiting = only(store.take_due(now).unwrap());
        closing.repository = subscription_target("acme/other", 17).repository;
        store.hear(&closing, now).unwrap();
        assert_eq!(
            store.cancel_subscription(
                &anchor,
                Some(&anchor),
                summary.id,
                Some(&summary.links[removed])
            ),
            Ok(CancelledWake::LinkRemoved)
        );
        let killed = temporary();
        copy_wakes(directory.path(), killed.path());
        let restored = wakes::restored_wakes(killed.path(), store.bounds());
        let replay = only(restored.take_due(restored.next_at().unwrap()).unwrap());
        for (active, turn) in [(&store, waiting), (&restored, replay)] {
            let listed = active.list_subscriptions(&anchor, Some(&anchor), now);
            assert!(listed[0].links.is_empty());
            assert_eq!(listed[0].queued, [summary.links[1 - removed].clone()]);
            let (text, ticket) = begun(active, turn);
            assert!(
                text.contains(&summary.links[1 - removed].to_string()),
                "{text}"
            );
            assert!(
                !text.contains(&summary.links[removed].to_string()),
                "{text}"
            );
            assert_eq!(text.matches("It was merged").count(), 1);
            assert!(text.contains("This watch has ended"), "{text}");
            ticket.settle(HANDLED).unwrap();
            assert!(wakes::stored_wakes(active).is_empty());
            assert!(active.next_at().is_none());
        }
    }
}

#[test]
fn only_cancelling_the_whole_watch_discards_a_closed_issues_news() {
    for whole in [false, true] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let anchor = subscription_anchor();
        let now = SystemTime::now();
        let mut watch = request(subscription_target("acme/other", 17), "note".into());
        watch
            .links
            .push("https://github.com/acme/widget/issues/17".parse().unwrap());
        let Subscribed::New(summary) = store
            .subscribe(anchor.clone(), watch, now, FOLLOWED)
            .unwrap()
        else {
            panic!("new watch")
        };
        store.hear(&report(News::IssueClosed), now).unwrap();
        assert_eq!(
            wakes::stored_wakes(&store)[0]["kind"]["target"],
            json!([summary.links[0]])
        );
        let link = (!whole).then_some(&summary.links[0]);
        store
            .cancel_subscription(&anchor, Some(&anchor), summary.id, link)
            .unwrap();
        let bounds = store.bounds();
        drop(store);
        let restored = wakes::restored_wakes(directory.path(), bounds);
        if whole {
            assert!(restored.next_at().is_none());
        } else {
            let (text, ticket) = begun(
                &restored,
                only(restored.take_due(restored.next_at().unwrap()).unwrap()),
            );
            assert!(
                text.contains("/issues/17: It was closed") && text.contains("This watch has ended"),
                "{text}"
            );
            ticket.settle(HANDLED).unwrap();
        }
        assert!(wakes::stored_wakes(&restored).is_empty());
    }
}

#[test]
fn removing_a_link_drops_only_its_waiting_events_even_after_restart() {
    for shared in [false, true] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let anchor = subscription_anchor();
        let now = SystemTime::now();
        let mut watch = request(subscription_target("acme/widget", 17), "note".into());
        let pr = watch.links[0].clone();
        let issue = "https://github.com/acme/widget/issues/42".parse().unwrap();
        watch.links.push(issue);
        if shared {
            watch.links.push(
                "https://github.com/acme/widget/actions/runs/1"
                    .parse()
                    .unwrap(),
            );
        }
        let Subscribed::New(summary) = store
            .subscribe(anchor.clone(), watch, now, FOLLOWED)
            .unwrap()
        else {
            panic!("new watch")
        };
        let id = summary.id;
        store.hear(&finished(1, 1), now).unwrap();
        let waiting = only(store.take_due(now).unwrap());
        store.hear(&finished(2, 1), now).unwrap();
        let other =
            Anchor::from_inbound(&wakes::slack_message("follow"), &journal_route()).unwrap();
        assert_eq!(
            store.cancel_subscription(&other, None, id, Some(&pr)),
            Err(WakeRefusal::NotFound)
        );
        assert_eq!(
            store.cancel_subscription(&anchor, Some(&anchor), id, Some(&pr)),
            Ok(CancelledWake::LinkRemoved)
        );
        let killed = temporary();
        copy_wakes(directory.path(), killed.path());
        let restored = wakes::restored_wakes(killed.path(), store.bounds());
        let due = restored.take_due(now + Duration::from_secs(60)).unwrap();
        if shared {
            for (active, waiting) in [(&store, waiting), (&restored, only(due))] {
                let (text, ticket) = begun(active, waiting);
                assert!(
                    text.contains("/actions/runs/1") && text.matches("#1 finished").count() == 1,
                    "{text}"
                );
                assert!(
                    !text.contains("/pull/") && !text.contains("#2 finished"),
                    "{text}"
                );
                ticket.settle(HANDLED).unwrap();
            }
        } else {
            assert!(due.fired.is_empty());
            let message = waiting.fired.into_inbound();
            let MessageId::Wake { turn, .. } = &message.message_id else {
                panic!("a wake")
            };
            assert!(store.start_news(id, turn).is_none());
            assert!(!message.message_id.starts_its_turn());
            waiting.ticket.settle(HANDLED).unwrap();
        }
        for active in [&store, &restored] {
            let remaining = active.list_subscriptions(&anchor, Some(&anchor), now);
            assert_eq!(remaining[0].links, summary.links[1..2]);
            assert_eq!(
                active.cancel_subscription(&anchor, Some(&anchor), id, Some(&summary.links[1])),
                Ok(CancelledWake::BeforeItsTurn)
            );
            assert!(wakes::stored_wakes(active).is_empty());
        }
    }
}

#[test]
fn a_follow_cancelled_while_its_turn_waits_never_starts_it() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let id = follow(&store, anchor.clone(), now).id;
    store.hear(&finished(1, 1), now).unwrap();
    let crate::wake::Delivery {
        fired,
        ticket: _ticket,
    } = only(store.take_due(now).unwrap());
    let waiting = fired.into_inbound();
    assert_eq!(
        store.cancel_subscription(&anchor, Some(&anchor), id, None),
        Ok(CancelledWake::BeforeItsTurn)
    );
    assert!(!waiting.message_id.starts_its_turn());
}

async fn session_wakes(
    directory: &Path,
    message: &InboundMessage,
    events: Value,
    ids: Value,
    receives: Option<Value>,
) -> crate::wake::SessionWakes {
    let mut document = document(directory);
    document["transports"][0] =
        json!({"kind":"githubWebhook","name":"github","bind":"127.0.0.1:9080","secretEnv":"PATH"});
    if let Some(receives) = receives {
        document["transports"][0]["receives"] = receives;
    }
    document["routes"] = json!({});
    for (i, id) in ids.as_array().unwrap().iter().enumerate() {
        document["routes"][format!("/github/github/channel/repo{i}")] =
            json!({"id":id,"memory":{"mode":"oneShot"},"agent":"reviewer","githubEvents":events});
    }
    let config = resolved(directory, &document).await;
    let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    crate::wake::SessionWakes::new(
        (
            Anchor::from_inbound(message, &journal_route()).unwrap(),
            message.asked_at(),
        ),
        dekopon_agent::IdSequence::for_session(),
        wakes::wake_store(directory),
        (
            ResolvedBroker {
                socket_path: directory.join("absent.sock"),
                server_uid: crate::current_uid(),
                frame: FrameLimits::default(),
                connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
            },
            Arc::new(routes),
        ),
        dekopon_shell::Interpreter::new(
            dekopon_process::Limits::default(),
            dekopon_test_support::shell_threads(),
        ),
        None,
    )
}

async fn asks_to_follow(
    message: &InboundMessage,
    events: Value,
    ids: Value,
) -> Result<Subscribed, WakeRefusal> {
    session_wakes(temporary().path(), message, events, ids, None)
        .await
        .with_speaker(message, None)
        .subscribe(
            request(subscription_target("acme/widget", 17), "note".into()),
            &wakes::probe_tree(),
        )
}

#[tokio::test]
async fn consent_for_a_watch_without_comments_does_not_cover_comment_turns() {
    let directory = temporary();
    let message = wakes::slack_message("follow");
    let wakes = session_wakes(
        directory.path(),
        &message,
        json!(["workflow_run"]),
        json!(["acme.widget"]),
        Some(json!({"acme":["workflow_run","pull_request","issue_comment"]})),
    )
    .await
    .with_speaker(&message, Some(&"alice".parse().unwrap()));
    let offer = |comments| {
        let mut watch = request(subscription_target("acme/widget", 42), "review".into());
        watch.comments = comments;
        watch.consent = dekopon_agent::wake::WatchConsent::Suggested;
        let Err(WakeRefusal::Offer(question)) = wakes.subscribe(watch, &wakes::probe_tree()) else {
            panic!("expected confirmation")
        };
        assert_eq!(question.question.contains("registered writers"), comments);
        let dekopon_shell::QuestionKind::ConfirmRepeat(key) = question.kind else {
            panic!("expected a repeating watch proposal")
        };
        key
    };
    assert_ne!(offer(false), offer(true));
    assert!(wakes.list_subscriptions().unwrap().is_empty());
}

#[tokio::test]
async fn only_a_personal_watch_owner_can_join_and_only_for_an_explicit_request() {
    use crate::settings::{Patch, RepeatChoice};
    use dekopon_agent::wake::WatchConsent::{Requested, Suggested};
    let space = subscription_wake();
    let mut personal = wakes::slack_message("follow");
    personal.message_id = space.message_id.clone();
    let owner = "alice".parse().unwrap();
    for (message, choice) in [
        (&space, None),
        (&personal, None),
        (&personal, Some(RepeatChoice::Never)),
        (&personal, Some(RepeatChoice::NotFor30Days)),
    ] {
        let directory = temporary();
        if let Some(choice) = choice {
            wakes::wake_store(directory.path())
                .durable_for_test()
                .unwrap()
                .patch_settings(
                    &owner,
                    &journal_route().agent,
                    Patch::repeating_wakes(choice),
                )
                .unwrap();
        }
        let wakes = session_wakes(
            directory.path(),
            message,
            json!(["workflow_run"]),
            json!(["acme.widget"]),
            None,
        )
        .await
        .with_speaker(message, Some(&owner));
        let follow = |consent| {
            wakes.subscribe(
                dekopon_agent::wake::SubscriptionRequest {
                    consent,
                    ..request(subscription_target("acme/widget", 42), "review".into())
                },
                &wakes::probe_tree(),
            )
        };
        assert_eq!(follow(Requested).unwrap_err(), WakeRefusal::NoButtons);
        wakes.person_wrote(&Subject::slack_user(TEAM, "U2").unwrap());
        assert_eq!(follow(Requested).unwrap_err(), WakeRefusal::NoButtons);
        wakes.person_wrote(message.subject.name());
        assert_eq!(follow(Suggested).unwrap_err(), WakeRefusal::NoButtons);
        if crate::wake::space_wake(message) {
            assert_eq!(follow(Requested).unwrap_err(), WakeRefusal::NoButtons);
        } else if choice.is_some() {
            assert!(matches!(
                follow(Requested),
                Err(WakeRefusal::Offer(question))
                    if matches!(question.kind, dekopon_shell::QuestionKind::ConfirmRepeat(_))
            ));
            assert!(wakes.list_subscriptions().unwrap().is_empty());
        } else {
            assert!(matches!(follow(Requested), Ok(Subscribed::New(_))));
        }
    }
}

#[tokio::test]
async fn a_repository_whose_runs_no_route_lists_is_refused_with_the_timed_form() {
    let message = wakes::slack_message("follow");
    let heard = asks_to_follow(&message, json!(["workflow_run"]), json!(["acme.widget"])).await;
    assert!(matches!(heard, Ok(Subscribed::New(_))));
    for (events, ids) in [
        (json!(["pull_request"]), json!(["acme.widget"])),
        (json!(["workflow_run"]), json!(["acme.other"])),
    ] {
        let refused = asks_to_follow(&message, events, ids).await.unwrap_err();
        assert_eq!(
            refused,
            WakeRefusal::RunsNotRouted(subscription_target("acme/widget", 17))
        );
        let refusal = refused.to_string();
        assert!(
            refusal.contains("wake when 'gh pr checks 17 -R acme/widget"),
            "{refusal}"
        );
    }
}

#[tokio::test]
async fn workflow_and_branch_links_need_workflow_run_before_consent() {
    let directory = temporary();
    let message = wakes::slack_message("follow");
    let wakes = session_wakes(
        directory.path(),
        &message,
        json!(["pull_request"]),
        json!(["acme.widget"]),
        None,
    )
    .await
    .with_speaker(&message, None);
    for page in ["actions/workflows/ci.yml", "tree/main", "commits/main"] {
        let mut watch = request(subscription_target("acme/widget", 17), "note".into());
        watch.links = vec![
            format!("https://github.com/acme/widget/{page}")
                .parse()
                .unwrap(),
        ];
        watch.consent = dekopon_agent::wake::WatchConsent::Suggested;
        let expected = WakeRefusal::NotSent {
            link: watch.links[0].clone(),
            kind: "workflow runs",
            owner: "acme".into(),
        };
        assert_eq!(
            wakes.subscribe(watch, &wakes::probe_tree()).unwrap_err(),
            expected
        );
    }
}

#[tokio::test]
async fn a_whatsapp_follow_ends_while_its_last_turn_can_still_be_sent() {
    let mut message = wakes::slack_message("follow");
    message.transport_kind = dekopon_broker_protocol::ChatTransportKind::Whatsapp;
    let Subscribed::New(summary) =
        asks_to_follow(&message, json!(["workflow_run"]), json!(["acme.widget"]))
            .await
            .unwrap()
    else {
        panic!("a new follow")
    };
    assert!(summary.expires_in <= Duration::from_secs(23 * 60 * 60));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_wake_decline_makes_no_slack_http_calls() {
    let directory = temporary();
    let (broker, _observed) = host_stub_broker(
        directory.path(),
        vec![ResponseEnvelope::chat_capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
            Some("channel-space".parse().unwrap()),
        )],
    )
    .await;
    let models = ModelScript::new([decline_reply()]);
    let running = runner(broker, Arc::clone(&models), 4);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let transport = slack(&http.base);
    let message = subscription_wake();
    let mut bound = route(model_config());
    bound.transport = message.transport.clone();
    run_session(running, bound, message, transport.driver()).await;
    assert_eq!(models.requests(), 1);
    assert!(http.calls().is_empty());
}

pub(super) fn subscription_wake() -> InboundMessage {
    let mut message = owned_slack_message("Refresh this PR and decline if unchanged.", false);
    message.subject = dekopon_core::AttestedSubject::one(subscription_anchor().subject().clone())
        .expect("one-form subject");
    message.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: dekopon_agent::wake::WakeId(1),
        notice: "review".into(),
        origin: crate::wake::WakeOrigin::Subscription(
            crate::pr_subscription::Subscription::new(
                request(subscription_target("acme/widget", 17), String::new()).links,
                Vec::new(),
                Vec::new(),
                None,
            )
            .leading_batch(),
        ),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    message.thread_continuation = None;
    message
}

#[tokio::test]
async fn a_revoked_space_subscription_wake_makes_no_slack_http_calls() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let refusal = dekopon_broker_protocol::SessionRefusal::AgentDenied {
        principal: "channel-space".parse().unwrap(),
    };
    let (broker, mut observed) = host_stub_broker(
        directory.path(),
        vec![ResponseEnvelope::session_refused(&refusal)],
    )
    .await;
    let models = ModelScript::new([]);
    let running = runner(broker, Arc::clone(&models), 4);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let transport = slack(&http.base);
    let mut bound = route(model_config());
    bound.transport = "workspace-slack".into();
    run_session(running, bound, subscription_wake(), transport.driver()).await;
    assert_eq!(models.requests(), 0);
    assert!(http.calls().is_empty());
    let request = observed.try_recv().expect("fresh space authorization");
    let BrokerRequest::Capabilities {
        attestation: Some(claim),
        ..
    } = request.request
    else {
        panic!("space leg")
    };
    assert_eq!(claim.subjects.name(), subscription_anchor().subject());
    let scope = claim.scope.unwrap();
    assert_eq!(scope.trigger, dekopon_broker_protocol::Trigger::Wake);
    assert!(scope.participant.is_none());
    let rejections = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("message", "gateway.turn.rejected"),
            ("reason", "agent-denied"),
        ],
    );
    assert_eq!(rejections.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn subscription_authorization_and_connection_failures_remain_audited_without_slack_http_calls()
 {
    use dekopon_broker_protocol::{ERROR_UNAUTHENTICATED, SessionRefusal};
    for (response, event, reason) in [
        (
            Some(ResponseEnvelope::session_refused(
                &SessionRefusal::UnmappedSubject,
            )),
            "gateway.turn.rejected",
            Some("unmapped-subject"),
        ),
        (
            Some(ResponseEnvelope::error(ERROR_UNAUTHENTICATED, "refused")),
            "gateway.turn.rejected",
            Some("attestation-refused"),
        ),
        (
            Some(ResponseEnvelope::chat_capabilities(
                Vec::new(),
                Vec::new(),
                BTreeMap::new(),
                Some("channel-space".parse().unwrap()),
            )),
            "gateway.turn.rejected",
            Some("wake-delivery-not-authorized"),
        ),
        (None, "gateway.turn.failed", None),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let broker = if let Some(response) = response {
            stub_broker(directory.path(), vec![response]).await.0
        } else {
            ResolvedBroker {
                socket_path: directory.path().join("absent.sock"),
                server_uid: crate::current_uid(),
                frame: FrameLimits::default(),
                connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
            }
        };
        let models = ModelScript::new([]);
        let running = runner(broker, Arc::clone(&models), 4);
        let http = spawn_http_mock(slack_handler(Vec::new()));
        let transport = slack(&http.base);
        let mut bound = route(model_config());
        bound.transport = "workspace-slack".into();
        run_settled(running, bound, subscription_wake(), transport.driver()).await;
        assert_eq!(models.requests(), 0);
        assert!(http.calls().is_empty());
        let records = capture.events_where("dekopon_gatewayd", &[("message", event)]);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].field("reason"), reason);
    }
}

#[tokio::test]
async fn busy_subscription_wakes_remain_audited_without_slack_http_calls() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let models = ModelScript::new([]);
    let running = runner(broker, Arc::clone(&models), 1);
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let transport = slack(&http.base);
    let mut bound = route(model_config());
    bound.transport = "workspace-slack".into();
    let _held = running
        .gate
        .admit_probe(("dev".into(), "another-conversation".into()))
        .unwrap();
    run_session(
        Arc::clone(&running),
        bound,
        subscription_wake(),
        transport.driver(),
    )
    .await;
    assert_eq!(models.requests(), 0);
    assert!(http.calls().is_empty());
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("message", "gateway.turn.rejected"), ("reason", "busy")]
            )
            .len(),
        1
    );
}

#[test]
fn news_that_joins_a_late_turn_keeps_the_gateways_note_about_the_wait() {
    use crate::wake::{DeliveryDisposition, WaitLine};
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    store.reoffer_after.set(Duration::ZERO).unwrap();
    let now = SystemTime::now();
    follow(&store, subscription_anchor(), now);
    store.hear(&finished(1, 1), now).unwrap();
    let (text, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    assert!(text.starts_with("[gateway: there is news of"), "{text}");
    let wait = Duration::from_secs(3600);
    ticket
        .settle(DeliveryDisposition::OverBudget {
            until: SystemTime::now() + wait,
            line: WaitLine::Said,
        })
        .unwrap();
    store.hear(&finished(2, 1), now).unwrap();
    assert!(store.take_due(now + wait / 2).unwrap().fired.is_empty());
    let late = only(store.take_due(SystemTime::now() + wait).unwrap());
    store.hear(&finished(3, 1), now + wait).unwrap();
    let (text, ticket) = begun(&store, late);
    assert!(text.starts_with("[gateway: this was due at "), "{text}");
    for run in ["#1", "#2", "#3"] {
        assert!(text.contains(run), "{run}: {text}");
    }
    ticket.settle(HANDLED).unwrap();
    assert!(store.take_due(now + wait * 2).unwrap().fired.is_empty());
}

fn script_watch(store: &WakeStore, now: SystemTime, script: Option<&str>) -> SubscriptionSummary {
    let mut watch = request(subscription_target("acme/widget", 17), "report".into());
    watch.script = script.map(String::from);
    match store
        .subscribe(subscription_anchor(), watch, now, FOLLOWED)
        .unwrap()
    {
        Subscribed::New(summary) | Subscribed::Again { now: summary, .. } => summary,
    }
}

fn one_check(store: &WakeStore, now: SystemTime) -> crate::wake::Tick {
    let due = store.take_due(now).unwrap();
    assert!(due.fired.is_empty());
    assert_eq!(due.ticks.len(), 1);
    due.ticks.into_iter().next().unwrap()
}

fn run_check(tick: crate::wake::Tick, store: &WakeStore, now: SystemTime) -> crate::wake::Resolved {
    let shell = dekopon_shell::Interpreter::new(
        dekopon_process::Limits::default(),
        dekopon_test_support::shell_threads(),
    );
    let verdict = tick.run(&wakes::NoProviders, &shell);
    tick.resolve(store, verdict, now).unwrap()
}

#[test]
fn a_restart_keeps_each_look_separate_from_runs_arriving_during_the_check() {
    use crate::wake::{Resolved, Verdict};
    let now = SystemTime::now();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    script_watch(&store, now, Some(r#"echo "ready:$PREV""#));
    store.hear(&finished(1, 1), now).unwrap();
    let saved = temporary();
    copy_wakes(directory.path(), saved.path());
    let store = wakes::restored_wakes(saved.path(), store.bounds());
    let _interrupted = one_check(&store, now);
    store.hear(&finished(2, 1), now).unwrap();
    assert!(store.take_due(now).unwrap().ticks.is_empty());
    let running = temporary();
    copy_wakes(saved.path(), running.path());
    let store = wakes::restored_wakes(running.path(), store.bounds());
    let first = one_check(&store, now);
    assert!(matches!(
        first
            .resolve(
                &store,
                Verdict::Wait {
                    output: "discard me".into()
                },
                now
            )
            .unwrap(),
        Resolved::Rearmed
    ));
    store.hear(&finished(3, 1), now).unwrap();
    let waiting = temporary();
    copy_wakes(running.path(), waiting.path());
    let store = wakes::restored_wakes(waiting.path(), store.bounds());
    let early = store.take_due(now + Duration::from_secs(59)).unwrap();
    assert!(early.fired.is_empty() && early.ticks.is_empty());
    let later = now + Duration::from_secs(60);
    let Resolved::Fired(_delivery) = run_check(one_check(&store, later), &store, later) else {
        panic!("ready")
    };
    store.hear(&finished(4, 1), later).unwrap();
    let ready = temporary();
    copy_wakes(waiting.path(), ready.path());
    let store = wakes::restored_wakes(ready.path(), store.bounds());
    let (text, ticket) = begun(&store, only(store.take_due(later).unwrap()));
    assert!(
        text.contains("ready:") && !text.contains("discard me"),
        "{text}"
    );
    assert!(
        text.contains("#1 finished") && text.matches(" finished:").count() == 1,
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    let Resolved::Fired(delivery) = run_check(one_check(&store, later), &store, later) else {
        panic!("next batch")
    };
    let (text, ticket) = begun(&store, *delivery);
    for id in 2..=4 {
        assert!(text.contains(&format!("#{id} finished")), "{text}");
    }
    assert_eq!(text.matches(" finished:").count(), 3);
    ticket.settle(HANDLED).unwrap();
    assert!(store.take_due(later).unwrap().ticks.is_empty());
}

#[test]
fn renewal_replaces_or_removes_the_script_and_cancel_discards_a_running_result() {
    use crate::wake::Resolved;
    let now = SystemTime::now();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let id = script_watch(&store, now, Some("echo stale")).id;
    store.hear(&finished(1, 1), now).unwrap();
    let old = one_check(&store, now);
    assert_eq!(
        script_watch(&store, now, Some("echo offline; exit 7")).id,
        id
    );
    store.hear(&finished(2, 1), now).unwrap();
    assert!(matches!(run_check(old, &store, now), Resolved::Rearmed));
    let check = one_check(&store, now);
    let later = now + Duration::from_secs(3);
    store.put_back(check.id(), later).unwrap();
    assert!(store.take_due(now).unwrap().ticks.is_empty());
    let Resolved::Fired(delivery) = run_check(one_check(&store, later), &store, later) else {
        panic!("error turn")
    };
    let anchor = subscription_anchor();
    let listed = store.list_subscriptions(&anchor, Some(&anchor), later);
    let status = listed[0].to_string();
    assert!(
        status.contains("Script for matching runs: enabled.") && !status.contains("offline"),
        "{status}"
    );
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("exited 7")
            && text.contains("offline")
            && text.contains("#2 finished")
            && text.contains("#1 finished")
            && !text.contains("stale"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    assert_eq!(script_watch(&store, later, None).id, id);
    store.hear(&finished(3, 1), later).unwrap();
    let (text, ticket) = begun(&store, only(store.take_due(later).unwrap()));
    assert!(text.contains("#3 finished") && !text.contains("offline"));
    ticket.settle(HANDLED).unwrap();
    script_watch(&store, later, Some("echo gone"));
    store.hear(&finished(4, 1), later).unwrap();
    let cancelled = one_check(&store, later);
    store
        .cancel_subscription(&anchor, Some(&anchor), id, None)
        .unwrap();
    assert!(matches!(
        run_check(cancelled, &store, later),
        Resolved::Gone
    ));
    assert!(wakes::stored_wakes(&store).is_empty());
}

#[test]
fn closing_and_expiry_bypass_a_script_waiting_for_its_second_look() {
    for closing in [true, false] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = SystemTime::now();
        script_watch(&store, now, Some("exit 1"));
        store.hear(&finished(1, 1), now).unwrap();
        assert!(matches!(
            run_check(one_check(&store, now), &store, now),
            crate::wake::Resolved::Rearmed
        ));
        let (at, expected) = if closing {
            store
                .hear(&report(News::Closed { merged: true }), now)
                .unwrap();
            (now, "It was merged")
        } else {
            (now + FOLLOWED, "Time ran out")
        };
        let due = store.take_due(at).unwrap();
        assert!(due.ticks.is_empty());
        let (text, ticket) = begun(&store, only(due));
        assert!(
            text.contains(expected) && !text.contains("ci.yml"),
            "{text}"
        );
        ticket.settle(HANDLED).unwrap();
        assert!(wakes::stored_wakes(&store).is_empty());
    }
}

#[test]
fn a_script_reports_only_the_last_32_events_and_counts_the_rest() {
    let now = SystemTime::now();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    script_watch(&store, now, Some("echo ready"));
    for id in 1..=40 {
        store.hear(&finished(id, 1), now).unwrap();
    }
    let crate::wake::Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now)
    else {
        panic!("ready")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert!(text.contains("8 earlier events omitted"), "{text}");
    assert_eq!(text.matches(" finished:").count(), 32);
    assert!(text.contains("#9 finished") && text.contains("#40 finished"));
    ticket.settle(HANDLED).unwrap();
}

fn watch_pull_and_run(store: &WakeStore, now: SystemTime, script: &str) -> SubscriptionSummary {
    let mut watch = request(subscription_target("acme/widget", 17), "report".into());
    watch.script = Some(script.into());
    watch.links.push(
        "https://github.com/acme/widget/actions/runs/1"
            .parse()
            .unwrap(),
    );
    let Subscribed::New(summary) = store
        .subscribe(subscription_anchor(), watch, now, FOLLOWED)
        .unwrap()
    else {
        panic!("new watch")
    };
    summary
}

fn close_with_pending_run(store: &WakeStore, now: SystemTime) {
    store
        .hear(&report(News::Closed { merged: true }), now)
        .unwrap();
    let due = store.take_due(now).unwrap();
    assert!(due.ticks.is_empty());
    let (text, ticket) = begun(store, only(due));
    assert!(
        text.contains("/pull/17: It was merged") && !text.contains("ci.yml"),
        "{text}"
    );
    assert!(
        text.ends_with("[gateway: This watch has stopped following links. A pending run check may still wake you here.]"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
}

#[test]
fn a_pending_second_look_can_wake_the_chat_after_the_last_pull_closes() {
    use crate::wake::{Resolved, Verdict};
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    watch_pull_and_run(&store, now, "echo ready");
    let mut run = finished(1, 1);
    run.numbers.clear();
    store.hear(&run, now).unwrap();
    let wait = Verdict::Wait {
        output: String::new(),
    };
    assert!(matches!(
        one_check(&store, now).resolve(&store, wait, now).unwrap(),
        Resolved::Rearmed
    ));
    close_with_pending_run(&store, now);
    let later = now + Duration::from_secs(60);
    let Resolved::Fired(delivery) = run_check(one_check(&store, later), &store, later) else {
        panic!("run news")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("/actions/runs/1: ci.yml #1 finished") && text.contains("ready"),
        "{text}"
    );
    assert!(text.ends_with(ENDED), "{text}");
    ticket.settle(HANDLED).unwrap();
    assert!(wakes::stored_wakes(&store).is_empty());
}

#[test]
fn a_queued_run_can_finish_silently_after_the_last_pull_closes() {
    use crate::wake::Resolved;
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    watch_pull_and_run(&store, now, "exit 1");
    let mut run = finished(1, 1);
    run.numbers.clear();
    store.hear(&run, now).unwrap();
    close_with_pending_run(&store, now);
    assert!(matches!(
        run_check(one_check(&store, now), &store, now),
        Resolved::Rearmed
    ));
    let later = now + Duration::from_secs(60);
    assert!(matches!(
        run_check(one_check(&store, later), &store, later),
        Resolved::Gone
    ));
    assert!(wakes::stored_wakes(&store).is_empty());
}

#[test]
fn removing_a_link_during_a_check_keeps_only_the_surviving_match() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let summary = watch_pull_and_run(&store, now, "echo ready");
    store.hear(&finished(1, 1), now).unwrap();
    store.hear(&finished(2, 1), now).unwrap();
    let tick = one_check(&store, now);
    store
        .cancel_subscription(&anchor, Some(&anchor), summary.id, Some(&summary.links[0]))
        .unwrap();
    let crate::wake::Resolved::Fired(delivery) = run_check(tick, &store, now) else {
        panic!("remaining run")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("/actions/runs/1")
            && text.contains("ready")
            && !text.contains("/pull/17")
            && !text.contains("#2 finished"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    assert!(wakes::stored_wakes(&store).is_empty());
}

#[test]
fn renewing_the_note_keeps_the_second_look_and_the_next_batch_across_restart() {
    use crate::wake::{Resolved, Verdict};
    let now = SystemTime::now();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    script_watch(&store, now, Some("echo ready"));
    store.hear(&finished(1, 1), now).unwrap();
    let wait = || Verdict::Wait {
        output: String::new(),
    };
    one_check(&store, now).resolve(&store, wait(), now).unwrap();
    store.hear(&finished(2, 1), now).unwrap();
    let mut watch = request(subscription_target("acme/widget", 17), "updated".into());
    watch.script = Some("echo ready".into());
    store
        .subscribe(subscription_anchor(), watch, now, FOLLOWED)
        .unwrap();
    let saved = temporary();
    copy_wakes(directory.path(), saved.path());
    let store = wakes::restored_wakes(saved.path(), store.bounds());
    assert!(!store.follows(&finished(2, 1), now));
    assert!(store.take_due(now).unwrap().ticks.is_empty());
    let later = now + Duration::from_secs(60);
    assert!(matches!(
        one_check(&store, later)
            .resolve(&store, wait(), later)
            .unwrap(),
        Resolved::Rearmed
    ));
    let Resolved::Fired(delivery) = run_check(one_check(&store, later), &store, later) else {
        panic!("queued completion")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("updated")
            && text.contains("ready")
            && text.contains("#2 finished")
            && !text.contains("#1 finished"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
}

#[test]
fn renewal_applies_the_new_filter_to_unsettled_runs_with_or_without_a_script() {
    use crate::wake::Resolved;
    for script in [None, Some("echo updated")] {
        let now = SystemTime::now();
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        script_watch(&store, now, Some("exit 1"));
        store.hear(&finished(1, 1), now).unwrap();
        run_check(one_check(&store, now), &store, now);
        let mut pass = finished(2, 1);
        let News::RunFinished(run) = &mut pass.news else {
            panic!("run")
        };
        run.conclusion = dekopon_core::github::GithubWord::new("success").unwrap();
        store.hear(&pass, now).unwrap();
        store.hear(&finished(3, 1), now).unwrap();
        let mut watch = request(subscription_target("acme/widget", 17), "report".into());
        watch.script = script.map(String::from);
        watch
            .conclusions
            .push(dekopon_core::github::GithubWord::new("failure").unwrap());
        store
            .subscribe(subscription_anchor(), watch, now, FOLLOWED)
            .unwrap();
        let delivery = if script.is_some() {
            let Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now) else {
                panic!("new script")
            };
            *delivery
        } else {
            only(store.take_due(now).unwrap())
        };
        let (text, ticket) = begun(&store, delivery);
        assert!(
            text.contains("#1 finished")
                && !text.contains("#2 finished")
                && text.contains("#3 finished"),
            "{text}"
        );
        assert_eq!(text.contains("updated"), script.is_some());
        ticket.settle(HANDLED).unwrap();
    }
}

const WORKFLOW: &str = "https://github.com/acme/widget/actions/workflows/ci.yml";
const MAIN: &str = "https://github.com/acme/widget/tree/main";

fn workflow_watch(
    branches: &[&str],
    script: Option<&str>,
) -> dekopon_agent::wake::SubscriptionRequest {
    let mut watch = request(subscription_target("acme/widget", 17), "report".into());
    watch.links = vec![WORKFLOW.parse().unwrap()];
    watch.branches = branches
        .iter()
        .map(|name| GitRefName::new(name).unwrap())
        .collect();
    watch.script = script.map(String::from);
    watch
}

fn workflow_run(id: u64, branch: &str) -> PullRequestReport {
    PullRequestReport {
        local: Some(crate::pr_subscription::LocalRun {
            branch: GitRefName::new(branch).unwrap(),
            default_branch: Some(GitRefName::new("main").unwrap()),
            workflow: Some(WorkflowFile::new("ci.yml").unwrap()),
        }),
        ..finished(id, 1)
    }
}

fn assert_quiet(store: &WakeStore, at: SystemTime) {
    let due = store.take_due(at).unwrap();
    assert!(due.fired.is_empty() && due.ticks.is_empty());
}

fn assert_only_run(text: &str, link: &str, id: u64) {
    assert!(
        text.contains(&format!("- {link}: ci.yml #{id} finished: failure")),
        "{text}"
    );
    assert_eq!(text.matches(" finished:").count(), 1, "{text}");
}

fn wait_for_second_look(store: &WakeStore, now: SystemTime) {
    let wait = crate::wake::Verdict::Wait {
        output: String::new(),
    };
    one_check(store, now).resolve(store, wait, now).unwrap();
}

#[test]
fn workflow_renewal_never_reports_a_main_failure_as_a_release_failure() {
    for script in [None, Some("exit 1")] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = SystemTime::now();
        store
            .subscribe(
                subscription_anchor(),
                workflow_watch(&[], script),
                now,
                FOLLOWED,
            )
            .unwrap();
        store.hear(&workflow_run(1, "main"), now).unwrap();
        if script.is_some() {
            assert!(matches!(
                run_check(one_check(&store, now), &store, now),
                crate::wake::Resolved::Rearmed
            ));
        }

        let mut watch = workflow_watch(&["release/1.2"], None);
        watch.note = "Report a broken release build".into();
        store
            .subscribe(subscription_anchor(), watch, now, FOLLOWED)
            .unwrap();
        let later = now + Duration::from_secs(60);
        for at in [now, later] {
            assert_quiet(&store, at);
        }
        store.hear(&workflow_run(2, "release/1.2"), later).unwrap();
        let (text, ticket) = begun(&store, only(store.take_due(later).unwrap()));
        assert!(text.contains("Report a broken release build"), "{text}");
        assert_only_run(&text, WORKFLOW, 2);
        ticket.settle(HANDLED).unwrap();
    }
}

#[test]
fn renewal_filters_fired_runs_before_start_even_across_restart() {
    use crate::wake::Resolved;
    use dekopon_core::github::GithubWord;

    for reopen in [false, true] {
        for (checked, direct) in [(false, false), (true, false), (false, true)] {
            let directory = temporary();
            let mut store = wakes::wake_store(directory.path());
            let now = SystemTime::now();
            let watch = |script| {
                let mut watch = workflow_watch(&[], script);
                watch.conclusions = ["success", "failure"]
                    .map(|name| GithubWord::new(name).unwrap())
                    .into();
                watch
            };
            let script = Some("echo ready");
            store
                .subscribe(subscription_anchor(), watch(script), now, FOLLOWED)
                .unwrap();
            let mut pass = workflow_run(1, "main");
            let News::RunFinished(run) = &mut pass.news else {
                panic!("run")
            };
            run.conclusion = GithubWord::new("success").unwrap();
            store.hear(&pass, now).unwrap();
            if checked {
                store.hear(&workflow_run(2, "main"), now).unwrap();
            }
            let Resolved::Fired(mut delivery) = run_check(one_check(&store, now), &store, now)
            else {
                panic!("checked runs")
            };
            if direct {
                store
                    .subscribe(subscription_anchor(), watch(None), now, FOLLOWED)
                    .unwrap();
                store.hear(&workflow_run(2, "main"), now).unwrap();
            }
            if reopen {
                drop(delivery);
                drop(store);
                store = wakes::wake_store(directory.path());
                delivery = Box::new(only(store.take_due(store.next_at().unwrap()).unwrap()));
            }
            let mut renewed = watch(if direct { None } else { script });
            renewed.conclusions.remove(0);
            renewed.note = "Failures only".into();
            store
                .subscribe(subscription_anchor(), renewed, now, FOLLOWED)
                .unwrap();
            let saved = wakes::stored_wakes(&store);
            assert_eq!(saved[0]["kind"].get("result").is_some(), checked);
            let message = delivery.fired.into_inbound();
            let (id, turn) = message.message_id.subscription_turn().unwrap();
            let words = store.start_news(id, turn);
            if reopen {
                let killed = temporary();
                copy_wakes(directory.path(), killed.path());
                let restored = wakes::wake_store(killed.path());
                if let Some(expected) = &words {
                    let replay = only(restored.take_due(restored.next_at().unwrap()).unwrap());
                    let replayed = replay.fired.into_inbound();
                    let (_, turn) = replayed.message_id.subscription_turn().unwrap();
                    assert_eq!(restored.start_news(id, turn).as_ref(), Some(expected));
                    replay.ticket.settle(HANDLED).unwrap();
                }
                assert_quiet(&restored, now + Duration::from_secs(60));
            }
            if checked || direct {
                let words = words.unwrap();
                assert_eq!(words.notice, "Failures only");
                assert_eq!(words.text, words.batch.text(id, &words.notice));
                assert_only_run(&words.text, WORKFLOW, 2);
                assert_eq!(words.text.contains("ready"), checked);
            } else {
                assert!(words.is_none());
                assert!(!message.message_id.starts_its_turn());
                assert!(saved[0].get("pending").is_none());
            }
            delivery.ticket.settle(HANDLED).unwrap();
            assert_quiet(&store, now + Duration::from_secs(60));
        }
    }
}

#[test]
fn workflow_renewal_keeps_only_the_original_branch_match_and_unrelated_news() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let discussion = "https://github.com/acme/widget/discussions/17";
    let watch = |store: &WakeStore, branches: &[&str], note: &str| {
        let mut watch = workflow_watch(branches, None);
        watch.links.extend(
            [MAIN, discussion]
                .map(|link| link.parse::<dekopon_core::github::GithubLink>().unwrap()),
        );
        watch.note = note.into();
        store.subscribe(subscription_anchor(), watch, now, FOLLOWED)
    };
    watch(&store, &[], "watch").unwrap();
    store.hear(&workflow_run(1, "main"), now).unwrap();
    store.hear(&report(News::DiscussionAnswered), now).unwrap();
    let delivery = only(store.take_due(now).unwrap());
    watch(&store, &[], "updated note").unwrap();
    let durable = store.durable_for_test().unwrap();
    durable.deny_writes_for_test(true);
    assert_eq!(
        watch(&store, &["release"], "release"),
        Err(WakeRefusal::Store)
    );
    durable.deny_writes_for_test(false);
    let message = delivery.fired.into_inbound();
    let (id, turn) = message.message_id.subscription_turn().unwrap();
    let original = store.start_news(id, turn).unwrap();
    assert_eq!(original.notice, "updated note");
    assert_eq!(original.batch.calls(), 3);
    drop(delivery.ticket);
    drop(store);

    let store = wakes::wake_store(directory.path());
    let delivery = only(store.take_due(store.next_at().unwrap()).unwrap());
    watch(&store, &["release"], "release").unwrap();
    watch(&store, &[], "updated").unwrap();
    let message = delivery.fired.into_inbound();
    let (id, turn) = message.message_id.subscription_turn().unwrap();
    let words = store.start_news(id, turn).unwrap();
    assert_eq!(words.notice, "updated");
    assert_eq!(words.text, words.batch.text(id, &words.notice));
    assert_only_run(&words.text, MAIN, 1);
    assert!(words.text.contains("An answer was chosen."));
    assert_eq!(
        words.batch.admitted_links(),
        [MAIN, discussion].map(|link| link.parse().unwrap())
    );
    delivery.ticket.settle(HANDLED).unwrap();
    assert_quiet(&store, now);
}

#[test]
fn workflow_renewal_preserves_the_started_prefix_and_filters_later_arrivals() {
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    store
        .subscribe(
            subscription_anchor(),
            workflow_watch(&["main", "release"], None),
            now,
            FOLLOWED,
        )
        .unwrap();
    store.hear(&workflow_run(1, "main"), now).unwrap();
    let delivery = only(store.take_due(now).unwrap());
    let message = delivery.fired.into_inbound();
    let (id, turn) = message.message_id.subscription_turn().unwrap();
    let started = store.start_news(id, turn).unwrap();
    assert_only_run(&started.text, WORKFLOW, 1);
    store.hear(&workflow_run(2, "main"), now).unwrap();
    store.hear(&workflow_run(3, "release"), now).unwrap();
    let mut watch = workflow_watch(&["release"], None);
    watch.note = "release builds".into();
    store
        .subscribe(subscription_anchor(), watch, now, FOLLOWED)
        .unwrap();
    assert_eq!(store.start_news(id, turn).unwrap(), started);
    store.hear(&workflow_run(4, "release"), now).unwrap();
    assert_quiet(&store, now);
    delivery.ticket.settle(HANDLED).unwrap();
    let (text, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    assert!(
        text.contains("release builds")
            && text.contains("#3 finished")
            && text.contains("#4 finished"),
        "{text}"
    );
    assert_eq!(text.matches(" finished:").count(), 2, "{text}");
    ticket.settle(HANDLED).unwrap();
    assert_quiet(&store, now);
}

#[test]
fn workflow_renewal_filters_both_check_batches_across_restart() {
    use crate::wake::Resolved;
    let first = Some("echo original");
    for script in [first, Some("echo replacement"), None] {
        for (branches, survivor, reopen) in [
            (&["Main"][..], 2, false),
            (&[][..], 1, false),
            (&["Main"][..], 2, true),
            (&[][..], 1, true),
        ] {
            let directory = temporary();
            let mut store = wakes::wake_store(directory.path());
            let now = SystemTime::now();
            let watch = workflow_watch(&["main", "Main"], first);
            store
                .subscribe(subscription_anchor(), watch, now, FOLLOWED)
                .unwrap();
            store.hear(&workflow_run(1, "main"), now).unwrap();
            wait_for_second_look(&store, now);
            store.hear(&workflow_run(2, "Main"), now).unwrap();
            if reopen {
                drop(store);
                store = wakes::wake_store(directory.path());
            }
            store
                .subscribe(
                    subscription_anchor(),
                    workflow_watch(branches, script),
                    now,
                    FOLLOWED,
                )
                .unwrap();
            if reopen {
                drop(store);
                store = wakes::wake_store(directory.path());
            }
            let later = now + Duration::from_secs(60);
            let due = if script == first && survivor == 1 {
                assert_quiet(&store, later - Duration::from_secs(1));
                later
            } else if reopen && script.is_none() {
                store.next_at().unwrap()
            } else {
                now
            };
            let delivery = if script.is_some() {
                let Resolved::Fired(delivery) = run_check(one_check(&store, due), &store, due)
                else {
                    panic!("matching run")
                };
                *delivery
            } else {
                only(store.take_due(due).unwrap())
            };
            let (text, ticket) = begun(&store, delivery);
            assert_only_run(&text, WORKFLOW, survivor);
            assert_eq!(text.contains("original"), script == first);
            assert_eq!(
                text.contains("replacement"),
                script.is_some() && script != first
            );
            ticket.settle(HANDLED).unwrap();
            assert_quiet(&store, later);
        }
    }
}

#[test]
fn workflow_renewal_keeps_a_separate_branch_match_once_at_the_second_look() {
    use crate::wake::Resolved;
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let watch = |branches: &[&str], note: &str| {
        let mut watch = workflow_watch(branches, Some("echo ready"));
        watch.links.push(MAIN.parse().unwrap());
        watch.note = note.into();
        store
            .subscribe(subscription_anchor(), watch, now, FOLLOWED)
            .unwrap();
    };
    watch(&[], "watch");
    store.hear(&workflow_run(1, "main"), now).unwrap();
    wait_for_second_look(&store, now);
    watch(&[], "updated");
    assert_eq!(
        wakes::stored_wakes(&store)[0]["kind"]["check"]["current"][0]["links"],
        json!([WORKFLOW, MAIN])
    );
    assert_quiet(&store, now);
    watch(&["release/1.2"], "updated");
    let later = now + Duration::from_secs(60);
    assert_quiet(&store, later - Duration::from_secs(1));
    let Resolved::Fired(delivery) = run_check(one_check(&store, later), &store, later) else {
        panic!("branch match")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert_only_run(&text, MAIN, 1);
    assert!(
        text.contains("updated") && !text.contains(WORKFLOW),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    assert_quiet(&store, later);
}

#[test]
fn workflow_renewal_trusts_an_older_match_only_for_the_same_branch_selection() {
    use crate::pr_subscription::Subscription;
    for script in [None, Some("echo ready")] {
        let watch = workflow_watch(&["main", "next"], script);
        let mut subscription = Subscription::new(watch.links, vec![], watch.branches, watch.script);
        subscription.hear(&workflow_run(1, "main"), 0);
        let mut saved = serde_json::to_value(subscription).unwrap();
        let events = if script.is_some() {
            &mut saved["check"]["queued"]
        } else {
            &mut saved["news"]
        };
        events[0].as_object_mut().unwrap().remove("branch");
        let mut restored: Subscription = serde_json::from_value(saved).unwrap();
        let same = workflow_watch(&["next", "main"], script);
        restored.renew(vec![], same.branches, same.script, false);
        assert_eq!(restored.check_at().is_some(), script.is_some());
        assert_eq!(restored.has_news(), script.is_none());
        restored.renew(vec![], vec![GitRefName::new("main").unwrap()], None, false);
        assert!(!restored.has_waiting());
    }
}

#[test]
fn a_full_checked_turn_leaves_room_for_the_last_completion() {
    use crate::wake::Resolved;
    let now = SystemTime::now();
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    script_watch(&store, now, Some("echo ready"));
    for id in 1..=32 {
        store.hear(&finished(id, 1), now).unwrap();
    }
    let Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now) else {
        panic!("first turn")
    };
    store.hear(&finished(33, 1), now).unwrap();
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("1 earlier events omitted") && text.contains("ready"),
        "{text}"
    );
    assert_eq!(text.matches(" finished:").count(), 31);
    assert!(!text.contains("#1 finished") && !text.contains("#33 finished"));
    ticket.settle(HANDLED).unwrap();
    let Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now) else {
        panic!("last completion")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("#33 finished") && text.contains("ready"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
}

#[test]
fn overflow_preserves_the_active_verdict_and_the_newest_waiting_runs() {
    use crate::wake::{Resolved, Verdict};
    for second_look in [false, true] {
        let now = SystemTime::now();
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        script_watch(&store, now, Some("echo ready"));
        store.hear(&finished(1, 1), now).unwrap();
        let first = one_check(&store, now);
        let later = now + Duration::from_secs(60);
        let arrive = |ids: std::ops::RangeInclusive<u64>| {
            for id in ids {
                store.hear(&finished(id, 1), now).unwrap();
            }
        };
        arrive(2..=33);
        let result = if second_look {
            first
                .resolve(
                    &store,
                    Verdict::Wait {
                        output: String::new(),
                    },
                    now,
                )
                .unwrap();
            arrive(34..=41);
            assert!(store.take_due(now).unwrap().ticks.is_empty());
            run_check(one_check(&store, later), &store, later)
        } else {
            arrive(34..=41);
            first
                .resolve(
                    &store,
                    Verdict::Failed {
                        exit: dekopon_process::ExitCode::SYNTAX,
                        output: "broken".into(),
                    },
                    now,
                )
                .unwrap()
        };
        let Resolved::Fired(delivery) = result else {
            panic!("active check lost")
        };
        let (text, ticket) = begun(&store, *delivery);
        let expected = if second_look { "ready" } else { "broken" };
        assert!(
            text.contains("#1 finished") && text.contains(expected) && !text.contains("omitted"),
            "{text}"
        );
        ticket.settle(HANDLED).unwrap();
        let Resolved::Fired(delivery) = run_check(one_check(&store, later), &store, later) else {
            panic!("newest batch lost")
        };
        let (text, ticket) = begun(&store, *delivery);
        assert!(
            text.contains("9 earlier events omitted")
                && text.contains("#11 finished")
                && text.contains("#41 finished"),
            "{text}"
        );
        assert_eq!(text.matches(" finished:").count(), 31);
        ticket.settle(HANDLED).unwrap();
    }
}

#[test]
fn a_direct_run_after_renewal_cannot_carry_another_links_probe_output() {
    use crate::wake::Resolved;
    use dekopon_shell::HostActionAnswer;
    for cancel in [true, false] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let anchor = subscription_anchor();
        let now = SystemTime::now();
        let mut watch = request(subscription_target("acme/widget", 17), "report".into());
        watch
            .links
            .push("https://github.com/acme/other/pull/17".parse().unwrap());
        let checked = watch.links[0].clone();
        watch.script = Some("echo restricted".into());
        let Subscribed::New(summary) = store
            .subscribe(anchor.clone(), watch, now, FOLLOWED)
            .unwrap()
        else {
            panic!("new watch")
        };
        store.hear(&finished(1, 1), now).unwrap();
        let Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now) else {
            panic!("ready")
        };
        let mut other = finished(2, 1);
        other.repository = subscription_target("acme/other", 17).repository;
        store.hear(&other, now).unwrap();
        let mut renewed = request(subscription_target("acme/widget", 17), "renewed".into());
        renewed.links = summary.links;
        store
            .subscribe(anchor.clone(), renewed, now, FOLLOWED)
            .unwrap();
        if cancel {
            store
                .cancel_subscription(&anchor, Some(&anchor), summary.id, Some(&checked))
                .unwrap();
        }
        let message = delivery.fired.into_inbound();
        let MessageId::Wake { id, turn, .. } = message.message_id else {
            panic!("wake")
        };
        let mut words = store.start_news(id, &turn).unwrap();
        assert_eq!(words.text.contains("restricted"), !cancel);
        assert!(words.text.contains("#2 finished"), "{}", words.text);
        assert_eq!(
            words.batch.authorize(|link| if link == &checked {
                HostActionAnswer::Denied
            } else {
                HostActionAnswer::Allowed
            }),
            HostActionAnswer::Allowed
        );
        let text = words.batch.text(id, &words.notice);
        assert!(
            text.contains("#2 finished")
                && !text.contains("#1 finished")
                && !text.contains("restricted"),
            "{text}"
        );
        delivery.ticket.settle(HANDLED).unwrap();
    }
}

#[test]
fn overflow_delivers_all_closings_when_the_chat_has_budget_again() {
    use crate::wake::{DeliveryDisposition, Resolved, WaitLine};
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let mut watch = request(subscription_target("acme/widget", 1), "report".into());
    watch.script = Some("echo ready".into());
    watch.links.extend((2..=14).map(|number| {
        dekopon_core::github::GithubLink::Pull(subscription_target("acme/widget", number))
    }));
    store
        .subscribe(subscription_anchor(), watch, now, FOLLOWED)
        .unwrap();
    let hear = |mut event: PullRequestReport, number: u64| {
        event.numbers = vec![number.try_into().unwrap()];
        store.hear(&event, now).unwrap();
    };
    let merged = || report(News::Closed { merged: true });
    hear(merged(), 1);
    let (_, ticket) = begun(&store, only(store.take_due(now).unwrap()));
    let until = now + Duration::from_secs(3600);
    ticket
        .settle(DeliveryDisposition::OverBudget {
            until,
            line: WaitLine::Said,
        })
        .unwrap();
    for id in 1..=33 {
        hear(finished(id, 1), 4 + (id - 1) % 11);
    }
    hear(merged(), 2);
    hear(merged(), 3);
    let early = store.take_due(now).unwrap();
    assert!(early.fired.is_empty() && early.ticks.is_empty());
    let (text, ticket) = begun(&store, only(store.take_due(until).unwrap()));
    for number in 1..=3 {
        assert!(
            text.contains(&format!("/pull/{number}: It was merged")),
            "{text}"
        );
    }
    assert!(
        !text.contains("finished:") && !text.contains("omitted"),
        "{text}"
    );
    ticket.settle(HANDLED).unwrap();
    let Resolved::Fired(delivery) = run_check(one_check(&store, until), &store, until) else {
        panic!("queued runs")
    };
    let (text, ticket) = begun(&store, *delivery);
    assert!(
        text.contains("4 earlier events omitted") && text.contains("ready"),
        "{text}"
    );
    assert_eq!(text.matches(" finished:").count(), 29);
    for id in 5..=33 {
        assert!(text.contains(&format!("#{id} finished")), "{text}");
    }
    ticket.settle(HANDLED).unwrap();
    let due = store.take_due(until).unwrap();
    assert!(due.fired.is_empty() && due.ticks.is_empty());
}

#[test]
fn overflow_after_script_removal_keeps_the_waiting_verdict() {
    for remove_before_start in [true, false] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = SystemTime::now();
        script_watch(&store, now, Some("echo ready"));
        store.hear(&finished(1, 1), now).unwrap();
        let crate::wake::Resolved::Fired(delivery) = run_check(one_check(&store, now), &store, now)
        else {
            panic!("ready")
        };
        for id in 2..=32 {
            store.hear(&finished(id, 1), now).unwrap();
        }
        if remove_before_start {
            script_watch(&store, now, None);
        }
        store.hear(&finished(33, 1), now).unwrap();
        let (text, ticket) = begun(&store, *delivery);
        assert!(
            text.contains("ready") && text.contains("#1 finished"),
            "{text}"
        );
        if remove_before_start {
            assert!(
                text.contains("1 earlier events omitted") && !text.contains("#2 finished"),
                "{text}"
            );
            assert_eq!(text.matches(" finished:").count(), 32);
        } else {
            assert_eq!(text.matches(" finished:").count(), 1);
        }
        for id in 34..=65 {
            store.hear(&finished(id, 1), now).unwrap();
        }
        let omitted = if remove_before_start {
            1
        } else {
            script_watch(&store, now, None);
            33
        };
        ticket.settle(HANDLED).unwrap();
        let (text, ticket) = begun(&store, only(store.take_due(now).unwrap()));
        assert!(
            text.contains(&format!("{omitted} earlier events omitted"))
                && !text.contains("ready")
                && !text.contains("#1 finished"),
            "{text}"
        );
        assert_eq!(text.matches(" finished:").count(), 31);
        ticket.settle(HANDLED).unwrap();
    }
}

pub(super) fn visitor(id: u64) -> crate::transport::github::VerifiedComment {
    let News::Comment(comment) = comment(id, "nemi").news else {
        panic!("comment")
    };
    crate::transport::github::VerifiedComment {
        author: crate::transport::github::Author::Person,
        subject: comment.writer.subject,
        target: comment.writer.target,
        key: comment.key,
        body: format!("ferry-{id}"),
    }
}

#[test]
fn passive_quotes_survive_a_kill_until_one_admission_and_leave_later_arrivals() {
    use crate::session::quotes::{Offer, Scope};
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let target = subscription_target("acme/widget", 17);
    store
        .subscribe(
            anchor.clone(),
            request(target.clone(), "watch".into()),
            now,
            FOLLOWED,
        )
        .unwrap();
    store.quote(&visitor(1), now).unwrap();
    assert!(store.waiting_quotes(&anchor, Scope::Space, now).is_empty());
    let mut watch = request(target, "watch".into());
    watch.comments = true;
    store
        .subscribe(anchor.clone(), watch, now, FOLLOWED)
        .unwrap();
    store.quote(&visitor(1), now).unwrap();
    assert_eq!(store.next_at(), Some(now + FOLLOWED));
    let before = temporary();
    copy_wakes(directory.path(), before.path());
    let store = wakes::restored_wakes(before.path(), store.bounds());
    store.quote(&visitor(1), now).unwrap();
    assert!(!store.follows(&comment(1, "nemi"), now));
    assert!(
        store
            .waiting_quotes(&wakes::anchor(), Scope::Personal, now)
            .is_empty()
    );
    let offers = store.waiting_quotes(&anchor, Scope::Space, now);
    assert_eq!(offers.len(), 1);
    assert_eq!(offers[0].quotes.len(), 1);
    let prepare = || {
        let mut offer = Offer::default();
        offer.keys.push((offers[0].id, offers[0].quotes[0].key));
        crate::wake::store::NewsAdmission::for_message(
            &store,
            &wakes::slack_message("question"),
            offer,
        )
        .unwrap()
    };
    let (a, b) = (prepare(), prepare());
    store.quote(&visitor(2), now).unwrap();
    let keys = [offers[0].quotes[0].key];
    std::thread::scope(|scope| {
        let other = scope.spawn(|| b.admit(&keys));
        a.admit(&keys).unwrap();
        other.join().unwrap().unwrap();
        a.admit(&keys).unwrap();
        b.admit(&keys).unwrap();
        assert_eq!(a.consumed().unwrap().len() + b.consumed().unwrap().len(), 1);
    });
    let after = temporary();
    copy_wakes(before.path(), after.path());
    let store = wakes::restored_wakes(after.path(), store.bounds());
    assert!(!store.follows(&comment(1, "nemi"), now));
    let saved = serde_json::json!(wakes::stored_wakes(&store)).to_string();
    assert!(!saved.contains("ferry-1") && saved.contains("ferry-2"));
    let offers = store.waiting_quotes(&anchor, Scope::Space, now);
    assert_eq!(offers[0].quotes.len(), 1);
    assert_eq!(offers[0].quotes[0].body, "ferry-2");
}

#[test]
fn a_full_watch_sheds_old_quotes_before_wakes_and_retires_them_with_the_link() {
    use crate::session::quotes::Scope;
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = SystemTime::now();
    let anchor = subscription_anchor();
    let make_watch = || {
        let mut watch = request(subscription_target("acme/widget", 17), "watch".into());
        watch.links.push(dekopon_core::github::GithubLink::Issue(
            subscription_target("acme/widget", 18),
        ));
        watch.comments = true;
        watch
    };
    store
        .subscribe(anchor.clone(), make_watch(), now, FOLLOWED)
        .unwrap();
    store.hear(&finished(1, 1), now).unwrap();
    for id in 1..=34 {
        store.quote(&visitor(id), now).unwrap();
    }
    let waiting = store.waiting_quotes(&anchor, Scope::Space, now);
    let first = &waiting[0];
    assert_eq!(first.quotes.len(), 31);
    assert_eq!(first.quotes[0].body, "ferry-4");
    let row = &wakes::stored_wakes(&store)[0]["kind"];
    assert_eq!(row["news"][0]["run"]["id"], 1);
    assert_eq!(row["laterOmitted"], 3);
    store
        .cancel_subscription(
            &anchor,
            Some(&anchor),
            first.id,
            Some(&make_watch().links[0]),
        )
        .unwrap();
    assert!(
        !serde_json::json!(wakes::stored_wakes(&store))
            .to_string()
            .contains("ferry-")
    );
    let mut next = visitor(35);
    next.target.number = 18_u64.try_into().unwrap();
    store.quote(&next, now).unwrap();
    assert_eq!(
        store.waiting_quotes(&anchor, Scope::Space, now)[0]
            .quotes
            .len(),
        1
    );
    store
        .cancel_subscription(&anchor, Some(&anchor), first.id, None)
        .unwrap();
    assert!(wakes::stored_wakes(&store).is_empty());
    store
        .subscribe(anchor.clone(), make_watch(), now, FOLLOWED)
        .unwrap();
    store.quote(&visitor(36), now).unwrap();
    drop(store.take_due(now + FOLLOWED).unwrap());
    assert!(
        !serde_json::json!(wakes::stored_wakes(&store))
            .to_string()
            .contains("ferry-")
    );
}
