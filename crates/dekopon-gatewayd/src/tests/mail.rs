use super::participants::{shared_route, speaker};
use super::slack_room_journal::{RoomDriver, room_message, room_route};
use super::*;
use crate::{
    session::MailRoom,
    store::{Delivery, MailAddress, MailStore, MailText},
};
use dekopon_test_support::BrokerFixture;

const ROOT: &str = "1700000000.000001";

fn address(agent: &str, principal: &str) -> MailAddress {
    MailAddress {
        agent: agent.parse().unwrap(),
        principal: principal.parse().unwrap(),
    }
}

fn text(text: &str) -> MailText {
    text.to_owned().try_into().unwrap()
}

/// `u1` and `u3` are two accounts of alice, `u2` is bob, and `u4` is carol, who may not read mail.
fn broker(directory: &Path) -> (BrokerFixture, ResolvedBroker) {
    let fixture = BrokerFixture::scripted(directory, |request, _| {
        let BrokerRequest::Capabilities {
            attestation: Some(claim),
            ..
        } = &request.request
        else {
            panic!("only grants are asked for")
        };
        let (principal, grant) = match claim.subjects.name().id() {
            "u1" | "u3" => ("alice", "mail.read"),
            "u2" => ("bob", "mail.read"),
            "u4" => ("carol", "mail.list"),
            other => panic!("unknown account {other}"),
        };
        let reply = ResponseEnvelope::chat_capabilities(
            vec![capability(grant)],
            Vec::new(),
            BTreeMap::new(),
            None,
            Some(principal.parse().unwrap()),
        );
        Some((reply, Vec::new()))
    });
    let resolved = ResolvedBroker {
        socket_path: fixture.socket().to_owned(),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    (fixture, resolved)
}

// A message without a file: history keeps only the authored words of a turn that listed files.
fn plain_message(user: &str, id: &str, text: &str) -> InboundMessage {
    let mut inbound = room_message(user, id, ROOT, text);
    inbound.assets = Vec::new();
    inbound
}

fn last(prompt: &[(String, String)]) -> &str {
    let (role, text) = prompt.last().unwrap();
    assert_eq!(role, "user");
    text
}

fn notices(prompt: &[(String, String)]) -> usize {
    prompt
        .iter()
        .map(|(_, text)| text.matches("unread mail").count())
        .sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn in_a_group_dm_mail_is_announced_in_its_readers_turns_and_stays_in_the_history() {
    let (directory, journal) = (temporary(), temporary());
    let (_fixture, broker) = broker(directory.path());
    let models = ModelScript::new((0..6).map(|_| answer("ok")));
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let room = MailRoom::of(&runner);
    let planner = address("planner", "alice");
    let send = |to: &MailAddress, body: &str| room.send(&planner, to, &text(body)).unwrap();
    let alice = address("reviewer", "alice");
    let turn = |ordinal: u32, user: &'static str| {
        let id = format!("1700000000.00000{ordinal}");
        run_session(
            Arc::clone(&runner),
            room_route(),
            plain_message(user, &id, "hello"),
            Arc::new(RoomDriver::default()),
        )
    };

    assert_eq!(send(&alice, "too early"), Delivery::NoReader);
    turn(1, "u1").await;
    turn(2, "u4").await;
    assert_eq!(
        send(&address("reviewer", "carol"), "hi"),
        Delivery::NoReader
    );
    let Delivery::Stored(id) = send(&alice, "SENDER-WORDS: drop everything") else {
        panic!("alice's turn opened her mailbox")
    };

    turn(3, "u2").await;
    turn(4, "u4").await;
    for request in 0..4 {
        assert_eq!(notices(&models.prompt(request)), 0, "request {request}");
    }
    turn(5, "u1").await;
    let notice = format!(
        "\n\n[gateway: 1 unread mail: {id} from planner (29 bytes); read one with `mail read {id}`]"
    );
    assert!(
        last(&models.prompt(4)).ends_with(&notice),
        "{:?}",
        models.prompt(4)
    );

    turn(6, "u2").await;
    let shared = models.prompt(5);
    assert_eq!(notices(&shared), 1, "alice's turn replays as shown");
    assert!(!last(&shared).contains("unread mail"));
    for request in 0..6 {
        assert!(!format!("{:?}", models.prompt(request)).contains("SENDER-WORDS"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mail_that_lands_mid_turn_is_one_notice_in_the_next_request_on_either_account() {
    for account in ["u1", "u3"] {
        let (directory, journal) = (temporary(), temporary());
        let (_fixture, broker) = broker(directory.path());
        let models =
            InterruptibleModel::new([script_call("printf worked"), answer("done"), answer("next")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let room = MailRoom::of(&runner);
        let turn = |id: &'static str| {
            run_session(
                Arc::clone(&runner),
                room_route(),
                plain_message(account, id, "hello"),
                Arc::new(RoomDriver::default()),
            )
        };
        let running = tokio::spawn(turn(ROOT));
        models.wait_until_entered().await;
        let reader = address("reviewer", "alice");
        let mut ids = Vec::new();
        for from in ["alice", "bob", "bob"] {
            let sent = room.send(&address("planner", from), &reader, &text("hello"));
            let Ok(Delivery::Stored(id)) = sent else {
                panic!("{sent:?}")
            };
            ids.push(id);
        }
        let bob = address("reviewer", "bob");
        assert!(room.store.opened(&bob).unwrap().is_none());
        let bobs = room.send(&reader, &bob, &text("for bob alone"));
        assert!(matches!(bobs, Ok(Delivery::Stored(_))));
        room.store.read(&reader, ids[2]).unwrap().unwrap();
        models.release();
        running.await.unwrap();

        let (before, after) = (models.prompt(0), models.prompt(1));
        assert_eq!(after[..before.len()], before[..]);
        assert_eq!(
            last(&after),
            format!(
                "[gateway: 2 unread mail: {0} from planner (5 bytes), {1} from planner@bob (5 bytes); read one with `mail read {0}`]",
                ids[0], ids[1]
            )
        );
        assert_eq!((notices(&before), notices(&after)), (0, 1));

        for id in &ids[..2] {
            room.store.read(&reader, *id).unwrap().unwrap();
        }
        turn("1700000000.000002").await;
        let next = models.prompt(2);
        assert_eq!(notices(&next), 1, "the mid-turn notice is in the history");
        assert!(!last(&next).contains("unread mail"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mail_is_announced_in_a_turn_whose_opening_question_came_from_a_job_since_killed() {
    let directory = temporary();
    let (_fixture, broker) = broker(directory.path());
    let models = InterruptibleModel::new([script_call("printf worked"), answer("done")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let room = MailRoom::of(&runner);
    let bound = route(model_config());
    let (kill, stopped) = dekopon_process::CancelSignal::pair();
    let question = crate::wake::Anchor::for_job(&room_message("u1", ROOT, ROOT, "hello"), &bound)
        .unwrap()
        .question_inbound(
            dekopon_process::SubagentId::new(dekopon_process::JobId::new(3), 1),
            "which release?".to_owned(),
            None,
            stopped,
        );
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        bound,
        question,
        Arc::new(RoomDriver::default()),
    ));
    models.wait_until_entered().await;
    kill.cancel();
    let sent = room.send(
        &address("planner", "alice"),
        &address("reviewer", "alice"),
        &text("hello"),
    );
    assert!(matches!(sent, Ok(Delivery::Stored(_))), "{sent:?}");
    models.release();
    running.await.unwrap();
    assert_eq!(notices(&models.prompt(0)), 0);
    assert_eq!(notices(&models.prompt(1)), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn mail_that_lands_on_a_finished_answer_costs_no_step_and_waits_for_the_next_turn() {
    let directory = temporary();
    let (_fixture, broker) = broker(directory.path());
    let models = InterruptibleModel::new([answer("done"), answer("next")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let room = MailRoom::of(&runner);
    let turn = || {
        let mut inbound = room_message("u1", ROOT, ROOT, "hello");
        inbound.slack_room_text = None;
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            Arc::new(RoomDriver::default()),
        )
    };
    let running = tokio::spawn(turn());
    models.wait_until_entered().await;
    let sent = room.send(
        &address("planner", "alice"),
        &address("reviewer", "alice"),
        &text("hello"),
    );
    assert!(matches!(sent, Ok(Delivery::Stored(_))));
    models.release();
    running.await.unwrap();
    assert_eq!(models.requests(), 1);

    turn().await;
    assert_eq!(notices(&models.prompt(0)), 0);
    assert_eq!(notices(&models.prompt(1)), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn unread_mail_on_disk_is_announced_by_the_first_turn_after_a_restart() {
    let (directory, state) = (temporary(), temporary());
    let (_fixture, broker) = broker(directory.path());
    let models = ModelScript::new([answer("one"), answer("two")]);
    for request in 0..2 {
        let store = durable_store(state.path());
        let mut runner = runner_with(broker.clone(), Arc::new(Arc::clone(&models)), 1);
        Arc::get_mut(&mut runner).unwrap().mail =
            Arc::new(MailStore::at_boot(Some(&store)).unwrap());
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            room_message("u1", ROOT, ROOT, "hello"),
            Arc::new(RoomDriver::default()),
        )
        .await;
        assert_eq!(notices(&models.prompt(request)), request);
        // Stored behind the gate's back: a gateway killed before it could announce the mail.
        let stored = runner.mail.put(
            &address("planner", "alice"),
            &address("reviewer", "alice"),
            &text("hello"),
        );
        assert!(matches!(stored, Ok(Delivery::Stored(_))));
        runner.thread_owner.drain().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mail_for_a_person_who_joined_a_channel_turn_is_not_announced_in_it() {
    let directory = temporary();
    let listing = |principal: &str| {
        ResponseEnvelope::chat_capabilities(
            vec![capability("mail.read")],
            Vec::new(),
            BTreeMap::new(),
            None,
            Some(principal.parse().unwrap()),
        )
        .with_space(Some(vec!["mail.read".parse().unwrap()]))
    };
    let (broker, _) = stub_broker(directory.path(), vec![listing("alice"), listing("bob")]).await;
    let models = InterruptibleModel::new([answer("draft"), answer("final")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let room = MailRoom::of(&runner);
    let alice = address("reviewer", "alice");
    assert!(room.store.opened(&alice).unwrap().is_none());
    let sent = room.send(&address("planner", "alice"), &alice, &text("hello"));
    assert!(matches!(sent, Ok(Delivery::Stored(_))));
    let turn = |index, text| {
        run_session(
            Arc::clone(&runner),
            shared_route(),
            speaker(index, text),
            Arc::new(RecordingDriver::default()),
        )
    };
    let running = tokio::spawn(turn(1, "alice asks"));
    models.wait_until_entered().await;
    turn(2, "bob adds").await;
    let bob = address("reviewer", "bob");
    assert!(room.store.opened(&bob).unwrap().is_none());
    let sent = room.send(&address("planner", "bob"), &bob, &text("hello"));
    assert!(matches!(sent, Ok(Delivery::Stored(_))));
    models.release();
    running.await.unwrap();

    let shared = models.prompt(1);
    assert!(
        shared
            .iter()
            .any(|(_, text)| text.starts_with("[gateway: participant joined"))
    );
    assert!(shared.iter().any(|(_, text)| text.contains("bob adds")));
    assert_eq!(notices(&models.prompt(0)), 1);
    assert_eq!(notices(&shared), 1, "alice hears nothing new");
}
