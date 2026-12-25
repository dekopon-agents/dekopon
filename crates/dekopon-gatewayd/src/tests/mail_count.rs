use super::slack_room_journal::{RoomDriver, room_message, room_route};
use super::*;
use crate::{config::MailNotices, store::MailAddress};
use dekopon_broker_protocol::{Arg, BrokerResponse, RunOutcome};
use dekopon_test_support::BrokerFixture;
use std::io::Write as _;

const ROOT: &str = "1700000000.000001";
const FAILED: &str = "gateway_mail_count_failed";

enum Mail {
    Prints(&'static str),
    Fails(&'static str),
}

pub(super) fn mail_listing(grants: &[&str]) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        grants.iter().map(|grant| capability(grant)).collect(),
        vec!["mail".to_owned()],
        BTreeMap::new(),
        Some("alice".parse().unwrap()),
    )
}

pub(super) fn listed(result: InvocationResult) -> ResponseEnvelope {
    ResponseEnvelope {
        response: BrokerResponse::Ran {
            outcome: RunOutcome::Invoked {
                capability: "mail.list".parse().unwrap(),
                input: json!({}),
                secret_use: None,
                result,
                attached: vec![],
                removed: vec![],
                sent: vec![],
            },
        },
        ..mail_listing(&[])
    }
}

fn broker(
    directory: &Path,
    grants: &'static [&'static str],
    mail: impl IntoIterator<Item = Mail>,
) -> (BrokerFixture, ResolvedBroker) {
    let mut mail = mail.into_iter().collect::<VecDeque<_>>();
    let fixture = BrokerFixture::scripted(directory, move |request, mut descriptors| {
        if let BrokerRequest::Capabilities { .. } = &request.request {
            return Some((mail_listing(grants), vec![]));
        }
        let BrokerRequest::Run { .. } = &request.request else {
            panic!("only grants and the count are asked for: {request:?}")
        };
        let result = match mail.pop_front().expect("one count for each turn") {
            Mail::Prints(text) => {
                let mut stdout = fs::File::from(descriptors.pop().unwrap());
                std::thread::spawn(move || stdout.write_all(text.as_bytes()).unwrap());
                record_success()
            }
            Mail::Fails(error) => record_result(InvocationOutcome::Failed, Some(error)),
        };
        Some((listed(result), vec![]))
    });
    let resolved = ResolvedBroker {
        socket_path: fixture.socket().to_owned(),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    (fixture, resolved)
}

fn counting(route: crate::routes::BoundRoute) -> crate::routes::BoundRoute {
    crate::routes::BoundRoute {
        mail_notices: MailNotices::Command,
        ..route
    }
}

fn runs(broker: &mut BrokerFixture) -> Vec<BrokerRequest> {
    broker
        .recorded()
        .into_iter()
        .map(|envelope| envelope.request)
        .filter(|request| matches!(request, BrokerRequest::Run { .. }))
        .collect()
}

fn mentions_mail(prompt: &[(String, String)]) -> bool {
    prompt.iter().any(|(_, text)| text.contains("unread mail"))
}

async fn three_counted_turns(
    route: crate::routes::BoundRoute,
    turn: impl Fn(String) -> InboundMessage,
) -> [Vec<(String, String)>; 3] {
    let (directory, journal) = (temporary(), temporary());
    let (mut fixture, broker) = broker(
        directory.path(),
        &["mail.list"],
        ["2\n", "13\n", "0\n"].map(Mail::Prints),
    );
    let models = ModelScript::new((0..3).map(|_| answer("ok")));
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    for ordinal in 1..=3 {
        let mut inbound = turn(format!("1700000000.00000{ordinal}"));
        inbound.assets = Vec::new();
        let asker = inbound.subject.name().clone();
        run_session(
            Arc::clone(&runner),
            counting(route.clone()),
            inbound,
            Arc::new(RoomDriver::default()),
        )
        .await;
        let runs = runs(&mut fixture);
        let [
            BrokerRequest::Run {
                attestation: Some(claim),
                word,
                argv,
                ..
            },
        ] = runs.as_slice()
        else {
            panic!("one attested count for each turn: {runs:?}")
        };
        assert_eq!(word, "mail");
        assert!(
            matches!(argv.as_slice(), [Arg::Text(list), Arg::Text(count)] if list == "list" && count == "--count"),
            "{argv:?}"
        );
        assert_eq!(claim.agent.as_str(), "reviewer");
        assert_eq!(claim.subjects.name(), &asker);
    }
    let prompts = [0, 1, 2].map(|request| models.prompt(request));
    for (prompt, count) in prompts.iter().zip(["2", "13"]) {
        let notice = format!("\n\n[gateway: {count} unread mail; see `mail list`]");
        assert!(prompt.last().unwrap().1.ends_with(&notice), "{prompt:?}");
    }
    assert!(!prompts[2].last().unwrap().1.contains("unread mail"));
    prompts
}

#[tokio::test(flavor = "multi_thread")]
async fn turns_with_different_counts_share_the_whole_earlier_prompt() {
    let prompts = three_counted_turns(journal_route(), |id| InboundMessage {
        message_id: MessageId::Native(id),
        ..message("hello")
    })
    .await;
    assert_eq!(prompts[0][0].0, "system");
    for pair in prompts.windows(2) {
        assert_eq!(pair[1][..pair[0].len()], pair[0][..]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_dm_replays_each_counted_turn_as_it_was_sent() {
    let prompts =
        three_counted_turns(room_route(), |id| room_message("u1", &id, ROOT, "hello")).await;
    for pair in prompts.windows(2) {
        assert!(pair[1].contains(pair[0].last().unwrap()), "{pair:?}");
    }
}

#[tokio::test]
async fn a_count_that_fails_or_is_not_a_number_shows_nothing_and_logs_why_without_its_words() {
    for (mail, logged) in [
        (Mail::Prints("0\n"), 0),
        (Mail::Fails("SENDER-WORDS"), 1),
        (Mail::Prints("2 unread: SENDER-WORDS\n"), 1),
        (Mail::Prints(""), 1),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (mut fixture, broker) = broker(directory.path(), &["mail.list"], [mail]);
        let models = ModelScript::new([answer("ready")]);
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            runner_with(broker, Arc::new(Arc::clone(&models)), 1),
            counting(route(model_config())),
            message("hello"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), ["ready"]);
        assert_eq!(runs(&mut fixture).len(), 1);
        let prompt = models.prompt(0);
        assert!(!mentions_mail(&prompt), "{prompt:?}");
        assert!(!format!("{prompt:?}").contains("SENDER-WORDS"));
        let failures = capture
            .records()
            .into_iter()
            .filter(|record| record.field("event") == Some(FAILED))
            .collect::<Vec<_>>();
        assert_eq!(failures.len(), logged);
        assert!(!format!("{failures:?}").contains("SENDER-WORDS"));
    }
}

#[tokio::test]
async fn a_count_that_came_back_too_long_is_not_used() {
    let limit = crate::transport::MAX_INBOUND_TEXT_BYTES;
    for (blanks, used) in [(limit / 2, true), (limit, false)] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let count = format!("{}2\n", " ".repeat(blanks));
        let (_fixture, broker) = broker(
            directory.path(),
            &["mail.list"],
            [Mail::Prints(count.leak())],
        );
        let models = ModelScript::new([answer("ready")]);
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            runner_with(broker, Arc::new(Arc::clone(&models)), 1),
            counting(route(model_config())),
            message("hello"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), ["ready"]);
        assert_eq!(mentions_mail(&models.prompt(0)), used);
        let records = capture.records();
        let failure = records
            .iter()
            .find(|record| record.field("event") == Some(FAILED));
        assert_eq!(
            failure.map(|record| (record.field("exit_code"), record.field("truncated"))),
            (!used).then_some((Some("0"), Some("true")))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_model_is_asked_while_a_slow_count_has_still_not_answered() {
    let directory = temporary();
    let (broker, reached, answer_count) = parked_broker(
        directory.path(),
        vec![mail_listing(&["mail.list"])],
        listed(record_success()),
    )
    .await;
    let models = InterruptibleModel::new([answer("ready")]);
    let driver = Arc::new(RecordingDriver::default());
    let running = tokio::spawn(run_session(
        runner_with(broker, Arc::new(Arc::clone(&models)), 1),
        counting(timed_route(model_config(), Duration::from_secs(4))),
        message("hello"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    reached.notified().await;
    models.wait_until_entered().await;
    models.release();
    running.await.unwrap();
    answer_count.notify_one();
    assert_eq!(driver.replies(), ["ready"]);
    assert!(!mentions_mail(&models.prompt(0)));
}

#[tokio::test]
async fn only_a_turn_that_may_list_mail_counts_it_and_only_when_the_command_gives_the_notice() {
    let reader = MailAddress {
        agent: "reviewer".parse().unwrap(),
        principal: "alice".parse().unwrap(),
    };
    let asker = MailAddress {
        agent: "planner".parse().unwrap(),
        principal: "alice".parse().unwrap(),
    };
    for (notices, grants) in [
        (MailNotices::Command, &["mail.read"][..]),
        (MailNotices::Gateway, &["mail.read", "mail.list"][..]),
    ] {
        let directory = temporary();
        let (mut fixture, broker) = broker(directory.path(), grants, [Mail::Prints("7\n")]);
        let models = ModelScript::new([answer("ready")]);
        let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
        run_session(
            Arc::clone(&runner),
            crate::routes::BoundRoute {
                mail_notices: notices,
                ..route(model_config())
            },
            message("hello"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        assert!(runs(&mut fixture).is_empty());
        assert!(!mentions_mail(&models.prompt(0)));
        assert_eq!(
            runner.mail.others(&asker).unwrap(),
            std::slice::from_ref(&reader)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn with_the_command_giving_the_notice_the_gateways_own_mail_is_never_announced() {
    let directory = temporary();
    let (_fixture, broker) = broker(
        directory.path(),
        &["mail.read", "mail.list"],
        [Mail::Prints("0\n")],
    );
    let models = InterruptibleModel::new([script_call("printf worked"), answer("done")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let room = crate::session::MailRoom::of(&runner);
    let address = |agent: &str| MailAddress {
        agent: agent.parse().unwrap(),
        principal: "alice".parse().unwrap(),
    };
    let send = || {
        let text = "hello".to_owned().try_into().unwrap();
        let sent = room.send(&address("planner"), &address("reviewer"), &text);
        assert!(matches!(sent, Ok(crate::store::Delivery::Stored(_))));
    };
    assert!(room.store.opened(&address("reviewer")).unwrap().is_none());
    send();
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        counting(route(model_config())),
        message("hello"),
        Arc::new(RecordingDriver::default()),
    ));
    models.wait_until_entered().await;
    send();
    models.release();
    running.await.unwrap();
    assert!(!mentions_mail(&models.prompt(1)));
}

#[tokio::test]
async fn the_mail_notice_setting_reaches_every_route_and_defaults_to_the_gateways_own() {
    let root = temporary();
    let mut config = document(root.path());
    for (setting, expected) in [
        (Value::Null, MailNotices::Gateway),
        (json!({}), MailNotices::Gateway),
        (json!({"notices": "gateway"}), MailNotices::Gateway),
        (json!({"notices": "command"}), MailNotices::Command),
    ] {
        config["agentMail"] = setting;
        let table = RoutingTable::bind(
            &resolved(root.path(), &config).await,
            &catalog(true, Some("reasoning")),
        )
        .unwrap();
        assert!(!table.routes().is_empty());
        for route in table.routes() {
            assert_eq!(route.mail_notices, expected);
        }
    }
}
