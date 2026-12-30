use super::*;
use crate::{
    gateway::{Gateway, ResidentModels},
    store::{DurableStore, MailAddress, MailStore},
};
use dekopon_broker_protocol::{BrokerResponse, Generation, GenerationOutcome, ProtocolVersion};
use dekopon_test_support::BrokerFixture;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const MARK: &str = "mail-absent-since";

fn mailbox() -> MailAddress {
    MailAddress {
        agent: "reviewer".parse().unwrap(),
        principal: "alice".parse().unwrap(),
    }
}

fn people(digest: &str, people: &[&str]) -> Generation {
    Generation {
        digest: digest.repeat(64),
        people: people.iter().map(|name| name.parse().unwrap()).collect(),
        ..broker_generation(GenerationOutcome::Active)
    }
}

struct Settings {
    root: tempfile::TempDir,
    document: Value,
}

impl Settings {
    fn new() -> Self {
        let root = temporary();
        let reviewer = catalog_text(true, Some("reasoning"));
        let planner = reviewer.replace("name: reviewer", "name: planner");
        write_source(
            root.path().join("dekopon.yaml"),
            format!("{reviewer}---\n{planner}"),
        );
        let mut document = document(root.path());
        document["broker"]["serverUid"] = json!(crate::current_uid());
        Self { root, document }
    }

    fn route_to(&mut self, agent: &str) -> PathBuf {
        self.document["routes"]["/fauxlack/dev/dm"]["agent"] = json!(agent);
        write_config(self.root.path(), &self.document)
    }

    fn change_something_else(&mut self, model: &str) {
        self.document["models"]["local-qwen"]["model"] = json!(model);
        write_config(self.root.path(), &self.document);
    }

    fn broker(&self, generations: impl IntoIterator<Item = Generation>) -> BrokerFixture {
        BrokerFixture::answering(
            self.root.path(),
            generations.into_iter().map(|generation| ResponseEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                response: BrokerResponse::Generation(generation),
            }),
        )
    }
}

fn with_mail(store: &Arc<DurableStore>) -> Arc<MailStore> {
    let mail = Arc::new(MailStore::at_boot(Some(store)).unwrap());
    let text = "hello".to_owned().try_into().unwrap();
    let sent = mail.put(&mailbox(), &mailbox(), &text).unwrap();
    assert!(matches!(sent, crate::store::Delivery::Stored(_)));
    mail
}

fn age_the_mark(store: &DurableStore, days: u32) {
    store
        .expire_absent_mail(SystemTime::now(), |_| true)
        .unwrap();
    store
        .expire_absent_mail(SystemTime::now() - DAY * days, |_| false)
        .unwrap();
}

async fn gateway(path: PathBuf, mail: &Arc<MailStore>, broker: Generation) -> Gateway {
    let (candidate, _prepared) = crate::boot_candidate(&path).await.unwrap();
    let mut runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 1);
    Arc::get_mut(&mut runner).unwrap().mail = Arc::clone(mail);
    Gateway::new(
        runner,
        Arc::new(candidate.routes.clone()),
        Arc::default(),
        Arc::default(),
        Arc::default(),
    )
    .with_reload_owners(
        path,
        candidate,
        broker,
        ResidentModels {
            credentials: Arc::default(),
            proxy: None,
        },
    )
    .unwrap()
}

async fn start_and_stop(gateway: Gateway) {
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
    let outcome = gateway
        .serve(receiver, std::future::ready(()), Duration::from_secs(1))
        .await;
    assert!(matches!(outcome, crate::ServeOutcome::Shutdown));
}

#[tokio::test]
async fn mail_of_an_agent_a_reload_removed_returns_within_thirty_days_and_is_deleted_after() {
    let mut settings = Settings::new();
    let path = settings.route_to("reviewer");
    let store = durable_store(settings.root.path());
    let mail = with_mail(&store);
    let mut broker = settings.broker((0..4).map(|_| people("b", &["alice"])));
    let mut gateway = gateway(path, &mail, people("b", &["alice"])).await;
    let left = || {
        (
            mail.list(&mailbox()).unwrap().len(),
            store.meta_for_test(MARK).len(),
        )
    };

    settings.route_to("planner");
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(left(), (1, 1));
    age_the_mark(&store, 29);
    settings.route_to("reviewer");
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(left(), (1, 0));

    settings.route_to("planner");
    reconcile_to_observe(&mut gateway, &mut broker).await;
    age_the_mark(&store, 30);
    settings.change_something_else("next");
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(left(), (0, 0));
}

#[tokio::test]
async fn mail_of_a_person_the_broker_dropped_returns_within_thirty_days_and_is_deleted_after() {
    let mut settings = Settings::new();
    let path = settings.route_to("reviewer");
    let store = durable_store(settings.root.path());
    let mail = with_mail(&store);
    let mut broker = settings.broker([
        people("c", &["bob"]),
        people("b", &["alice"]),
        people("c", &["bob"]),
        people("d", &["bob"]),
    ]);
    let mut gateway = gateway(path, &mail, people("b", &["alice"])).await;
    let mut left = Vec::new();
    for aged in [29, 0, 30, 0] {
        reconcile_to_observe(&mut gateway, &mut broker).await;
        left.push((
            mail.list(&mailbox()).unwrap().len(),
            store.meta_for_test(MARK).len(),
        ));
        if aged > 0 {
            age_the_mark(&store, aged);
        }
    }
    assert_eq!(left, [(1, 1), (1, 0), (1, 1), (0, 0)]);
}

#[tokio::test]
async fn a_start_marks_forgets_and_deletes_like_a_reload() {
    for (agent, person) in [("planner", "alice"), ("reviewer", "bob")] {
        let mut settings = Settings::new();
        let mut left = Vec::new();
        for (agent, person, aged) in [
            (agent, person, 29),
            ("reviewer", "alice", 0),
            (agent, person, 30),
            (agent, person, 0),
        ] {
            let path = settings.route_to(agent);
            let store = durable_store(settings.root.path());
            let mail = if left.is_empty() {
                with_mail(&store)
            } else {
                Arc::new(MailStore::at_boot(Some(&store)).unwrap())
            };
            start_and_stop(gateway(path, &mail, people("b", &[person])).await).await;
            left.push((
                mail.list(&mailbox()).unwrap().len(),
                store.meta_for_test(MARK).len(),
            ));
            if aged > 0 {
                age_the_mark(&store, aged);
            }
        }
        assert_eq!(left, [(1, 1), (1, 0), (1, 1), (0, 0)], "{agent}@{person}");
    }
}

#[tokio::test]
async fn settings_that_are_not_in_force_mark_nothing_and_delete_nothing() {
    let mut settings = Settings::new();
    let path = settings.route_to("reviewer");
    let store = durable_store(settings.root.path());
    let mail = with_mail(&store);
    let mut gateway = gateway(path, &mail, people("b", &["alice"])).await;

    settings.route_to("planner");
    gateway.reconcile().await;
    assert!(store.meta_for_test(MARK).is_empty(), "no broker answered");

    let refused = Generation {
        outcome: GenerationOutcome::Refused,
        ..people("c", &["bob"])
    };
    let mut broker = settings.broker([refused]);
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert!(store.meta_for_test(MARK).is_empty(), "the broker refused");
    assert_eq!(mail.list(&mailbox()).unwrap().len(), 1);
}
