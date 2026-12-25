use axum::{
    Router,
    http::{Method, header::AUTHORIZATION},
};
use dekopon_broker_protocol::{
    BrokerResponse, FrameLimits, Generation, GenerationOutcome, ProtocolVersion, ResponseEnvelope,
    gateway_control::{
        ConfirmedKey, MAIL_PATH, MAIL_WHO_OPERATION, MAIL_WHO_PATH, MESSAGE_OPERATION,
    },
};
use dekopon_test_support::BrokerFixture;
use serde_json::Value;
use sha2::Digest as _;
use std::{collections::BTreeMap, fs};

use crate::{
    calls::LiveCalls,
    children::Children,
    control::{
        openapi, router,
        tests::{AUDIENCE, routes, scope, signing_fixture, stores},
    },
    gateway::{CurrentGeneration, Gateway},
    session::{MailRoom, run_session},
    store::{DurableSettings, DurableStore, MailStore, SyncMode},
    tests::{
        ModelScript, RecordingDriver, answer, broker_generation, capability, catalog_root,
        document, message, model_config, reconcile_to_observe, route, runner, temporary,
        write_config,
    },
};

use super::*;

const NO_SUCH_MAIL: &str =
    "there is no mail by that number in this mailbox; list the unread mail for its numbers";

struct Post {
    router: Router,
    signer: ConfirmedKey,
    generation: CurrentGeneration,
    _keys: tempfile::TempDir,
}

impl Post {
    async fn over(store: MailStore) -> Self {
        let calls = crate::children::tests::idle();
        Self::serving(named().await, MailRoom::over(store), calls).await
    }

    async fn serving(
        generation: CurrentGeneration,
        room: MailRoom,
        calls: (Arc<LiveCalls>, Arc<Children>),
    ) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (signer, verifier) = signing_fixture(directory.path(), AUDIENCE).await;
        let router = router(generation.clone(), verifier, stores(None), room, calls);
        Self {
            router,
            signer,
            generation,
            _keys: directory,
        }
    }

    async fn call(
        &self,
        who: (&str, &str),
        operation: &str,
        (method, path): (Method, &str),
        body: &str,
    ) -> (u16, String) {
        let scope = Scope {
            principal: who.1.parse().unwrap(),
            ..scope(who.0, "first")
        };
        self.call_in(&scope, operation, (method, path), body).await
    }

    async fn call_in(
        &self,
        scope: &Scope,
        operation: &str,
        (method, path): (Method, &str),
        body: &str,
    ) -> (u16, String) {
        let now = crate::control::clock().unwrap().as_secs();
        let digest = (method == Method::POST).then(|| sha2::Sha256::digest(body).into());
        let token = self
            .signer
            .sign_http(AUDIENCE, operation, scope, now..now + 15, digest)
            .unwrap();
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header(AUTHORIZATION, format!("Bearer {}", token.expose()))
            .body(Body::from(body.to_owned()))
            .unwrap();
        let response = tower_service::Service::call(&mut self.router.clone(), request)
            .await
            .unwrap();
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    async fn list(&self, who: (&str, &str)) -> Vec<Value> {
        let (status, body) = self
            .call(who, MAIL_LIST_OPERATION, (Method::GET, MAIL_PATH), "")
            .await;
        assert_eq!(status, 200, "{body}");
        serde_json::from_str(&body).unwrap()
    }

    async fn read(&self, who: (&str, &str), id: &str) -> (u16, String) {
        let path = format!("{MAIL_READ_PATH}/{id}");
        self.call(who, MAIL_READ_OPERATION, (Method::POST, &path), "")
            .await
    }

    async fn send(&self, who: (&str, &str), to: &str, text: &str) -> (u16, String) {
        let (operation, path) = if to.contains('@') {
            (MAIL_SEND_ACROSS_OPERATION, MAIL_SEND_ACROSS_PATH)
        } else {
            (MAIL_SEND_OPERATION, MAIL_SEND_PATH)
        };
        let path = format!("{path}/{to}");
        let body = json!({ "text": text }).to_string();
        self.call(who, operation, (Method::POST, &path), &body)
            .await
    }
}

async fn named() -> CurrentGeneration {
    let generation = routes().await;
    let people = ["alice", "bob"].map(|person| person.parse().unwrap());
    generation.replace_people_for_test(people.into());
    generation
}

const WRITER: (&str, &str) = ("writer", "alice");
const REVIEWER: (&str, &str) = ("reviewer", "alice");
const BOBS: (&str, &str) = ("reviewer", "bob");

fn stored_for(name: &str) -> (u16, String) {
    (200, format!("stored for {name}"))
}

async fn conforms(post: &Post) {
    for reader in [WRITER, REVIEWER, BOBS] {
        assert!(post.list(reader).await.is_empty());
    }
    let bodies = [
        "Which release?\n\nThe notes name two.".to_owned(),
        "From now on: été ✓\n.\n..two dots\n\ttabbed  \nno newline at the end".to_owned(),
        "\"".repeat(MailText::MAX_JSON_BYTES / 2 - 1),
    ];
    for body in &bodies {
        assert_eq!(
            post.send(WRITER, "reviewer", body).await,
            stored_for("reviewer")
        );
    }
    let unread = post.list(REVIEWER).await;
    assert_eq!(unread.len(), bodies.len());
    assert_eq!(unread[0]["from"], "writer");
    assert_eq!(unread[0]["subject"], "Which release?");
    assert_eq!(unread[1]["subject"], "From now on: été ✓");
    assert_eq!(unread[2]["subject"].as_str().unwrap().len(), 120);

    let id = |mail: &Value| mail["id"].as_str().unwrap().to_owned();
    for other in [BOBS, WRITER] {
        assert!(post.list(other).await.is_empty());
        assert_eq!(
            post.read(other, &id(&unread[0])).await,
            (404, NO_SUCH_MAIL.to_owned())
        );
    }
    assert_eq!(post.list(REVIEWER).await, unread);

    for (index, body) in bodies.iter().enumerate() {
        let first = post.read(REVIEWER, &id(&unread[index])).await;
        assert_eq!(first.0, 200);
        let message: Value = serde_json::from_str(&first.1).unwrap();
        assert_eq!(
            message,
            json!({"from": "writer", "sent": unread[index]["sent"], "text": body})
        );
        assert_eq!(post.list(REVIEWER).await, unread[index + 1..]);
        assert_eq!(post.read(REVIEWER, &id(&unread[index])).await, first);
    }

    assert_eq!(
        post.send(WRITER, "nobody", "hello").await,
        no_agent_at("nobody")
    );
    assert_eq!(
        post.send(WRITER, "reviewer@bob", "Across.").await,
        stored_for("reviewer@bob")
    );
    let across = post.list(BOBS).await;
    assert_eq!(across[0]["from"], "writer@alice");
    assert_eq!(
        post.send(BOBS, "writer@alice", "Back.").await,
        stored_for("writer@alice")
    );
    assert_eq!(post.list(WRITER).await[0]["from"], "reviewer@bob");
    for unknown in ["9999", "0", "01", "+1", "%31", "x", "99999999999999999999"] {
        assert_eq!(
            post.read(REVIEWER, unknown).await,
            (404, NO_SUCH_MAIL.to_owned()),
            "{unknown}"
        );
    }

    for _ in 0..100 {
        assert_eq!(post.send(WRITER, "reviewer", "more").await.0, 200);
    }
    assert_eq!(
        post.send(WRITER, "reviewer", "one too many").await,
        (
            409,
            "the mailbox of reviewer is full of unread mail, so nothing was stored; send this again after some is read".to_owned()
        )
    );
}

#[tokio::test]
async fn mail_routes_keep_one_contract_on_disk_and_in_memory() {
    let directory = tempfile::tempdir().unwrap();
    let settings = DurableSettings {
        path: directory.path().join("state.sqlite"),
        sync: SyncMode::Normal,
    };
    let acquired = DurableStore::acquire(&settings).unwrap();
    for store in [
        MailStore::at_boot(Some(&acquired.store)).unwrap(),
        MailStore::at_boot(None).unwrap(),
    ] {
        conforms(&Post::over(store).await).await;
    }
}

#[tokio::test]
async fn a_send_names_its_recipient_only_in_the_path_its_operation_covers() {
    let post = Post::over(MailStore::at_boot(None).unwrap()).await;
    let body = r#"{"text":"hello"}"#;
    let send = |operation, path: String, body| {
        let post = &post;
        async move {
            post.call(WRITER, operation, (Method::POST, &path), body)
                .await
        }
    };
    let same = format!("{MAIL_SEND_PATH}/reviewer");
    let across = format!("{MAIL_SEND_ACROSS_PATH}/reviewer@bob");
    for (operation, path) in [
        (MAIL_SEND_OPERATION, &across),
        (MAIL_SEND_ACROSS_OPERATION, &same),
        (MESSAGE_OPERATION, &same),
        (MAIL_READ_OPERATION, &same),
    ] {
        assert_eq!(send(operation, path.clone(), body).await.0, 401, "{path}");
    }
    let person = "name one of this person's agents; /v1/mail/send-across/agent@person reaches another person's";
    for name in [
        "reviewer@bob",
        "reviewer@alice",
        "reviewer%40bob",
        "%72eviewer",
    ] {
        assert_eq!(
            send(
                MAIL_SEND_OPERATION,
                format!("{MAIL_SEND_PATH}/{name}"),
                body
            )
            .await,
            (404, person.to_owned())
        );
    }
    let agent = "name an agent and its person, as agent@person; /v1/mail/send/agent reaches this person's own";
    for name in [
        "reviewer",
        "@bob",
        "reviewer@",
        "reviewer%40bob",
        "reviewer@bob@x",
    ] {
        assert_eq!(
            send(
                MAIL_SEND_ACROSS_OPERATION,
                format!("{MAIL_SEND_ACROSS_PATH}/{name}"),
                body
            )
            .await,
            (404, agent.to_owned())
        );
    }
    let usage = r#"send {"text": string}"#;
    for (body, refusal) in [
        (r#"{"text":" \n"}"#, "the mail has no text"),
        (r#"{"text":"hi","from":"bob"}"#, usage),
        (r#"{"text":"hi","to":"reviewer@bob"}"#, usage),
        ("[]", usage),
    ] {
        assert_eq!(
            send(MAIL_SEND_OPERATION, same.clone(), body).await,
            (400, refusal.to_owned())
        );
    }
    let over = "\"".repeat(MailText::MAX_JSON_BYTES / 2 - 1) + "a";
    assert_eq!(
        post.send(WRITER, "reviewer", &over).await,
        (
            400,
            "the mail is over 8192 bytes as JSON; shorten it".to_owned()
        )
    );
    for reader in [REVIEWER, BOBS] {
        assert!(post.list(reader).await.is_empty());
    }
}

fn no_agent_at(name: &str) -> (u16, String) {
    (
        404,
        format!("there is no agent at {name}, so nothing was stored; check the name"),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn mail_sent_before_an_agents_first_turn_is_announced_in_it() {
    let directory = temporary();
    let fixture = BrokerFixture::answering(
        directory.path(),
        [ResponseEnvelope::chat_capabilities(
            vec![capability("mail.read")],
            Vec::new(),
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        )],
    );
    let broker = crate::config::ResolvedBroker {
        socket_path: fixture.socket().to_owned(),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let models = ModelScript::new([answer("ok")]);
    let runner = runner(broker, Arc::clone(&models), 1);
    let calls = crate::children::tests::idle();
    let post = Post::serving(named().await, MailRoom::of(&runner), calls).await;
    assert_eq!(
        post.send(WRITER, "reviewer", "hello").await,
        stored_for("reviewer")
    );

    run_session(
        runner,
        route(model_config()),
        message("good morning"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let prompt = models.prompt(0);
    let (_, asked) = prompt.last().unwrap();
    assert!(
        asked.ends_with(
            "[gateway: 1 unread mail: 1 from writer (5 bytes); read one with `mail read 1`]"
        ),
        "{asked}"
    );
}

#[tokio::test]
async fn an_agent_only_another_agent_can_start_has_no_address() {
    let post = Post::over(MailStore::at_boot(None).unwrap()).await;
    let routes = crate::children::tests::routes().await;
    assert!(
        routes
            .description("unrouted".parse().as_ref().unwrap())
            .is_some()
    );
    post.generation.replace_routes_for_test(routes);
    assert_eq!(
        post.send(WRITER, "helper", "hello").await,
        stored_for("helper")
    );
    assert_eq!(
        post.send(WRITER, "unrouted", "hello").await,
        no_agent_at("unrouted")
    );
    assert!(post.list(("unrouted", "alice")).await.is_empty());
}

#[tokio::test]
async fn a_reload_gives_and_takes_addresses_at_once_and_mail_outlives_its_agents_absence() {
    let root = catalog_root();
    let mut alone = document(root.path());
    alone["broker"]["serverUid"] = json!(crate::current_uid());
    let path = write_config(root.path(), &alone);
    let mut both = alone.clone();
    let mut added = alone["routes"][0].clone();
    added["agent"] = json!("newcomer");
    added["conversation"] = json!({"kind": ["directMessage"], "ids": ["new"]});
    both["routes"].as_array_mut().unwrap().push(added);
    let catalog = fs::read_to_string(root.path().join("dekopon.yaml")).unwrap();
    let newcomer = catalog.replace("name: reviewer", "name: newcomer");
    let settle = |document: &Value, catalog: String| {
        fs::write(root.path().join("dekopon.yaml"), catalog).unwrap();
        write_config(root.path(), document);
    };
    let with_newcomer = || settle(&both, format!("{catalog}\n---\n{newcomer}"));

    let (candidate, prepared) = crate::boot_candidate(&path).await.unwrap();
    let mut broker = BrokerFixture::answering(
        root.path(),
        [
            ("c", &["alice"][..]),
            ("c", &["alice"]),
            ("d", &["alice", "bob"]),
            ("d", &["alice", "bob"]),
            ("d", &["alice", "bob"]),
        ]
        .map(|(digest, people)| ResponseEnvelope {
            api_version: ProtocolVersion::V1Alpha3,
            response: BrokerResponse::Generation(Generation {
                digest: digest.repeat(64),
                people: people.iter().map(|name| name.parse().unwrap()).collect(),
                ..broker_generation(GenerationOutcome::Active)
            }),
        }),
    );
    let runner = runner(candidate.config.broker.clone(), ModelScript::forbidden(), 1);
    let room = MailRoom::of(&runner);
    let generation = prepared.generation;
    let calls = crate::children::tests::idle();
    let post = Post::serving(generation.clone(), room, calls).await;
    let mut gateway = Gateway::serving(runner, generation, Arc::default(), Arc::default())
        .with_reload(path, candidate, "b".repeat(64))
        .unwrap();
    let send = async |to, text| post.send(WRITER, to, text).await;

    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(send("reviewer", "hello").await, stored_for("reviewer"));
    assert_eq!(send("newcomer", "early").await, no_agent_at("newcomer"));

    with_newcomer();
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(send("newcomer", "before").await, stored_for("newcomer"));
    let bobs = "newcomer@bob";
    assert_eq!(send(bobs, "early").await, no_agent_at(bobs));

    // Only the broker's settings change here.
    reconcile_to_observe(&mut gateway, &mut broker).await;
    assert_eq!(send(bobs, "before").await, stored_for(bobs));

    settle(&alone, catalog.clone());
    reconcile_to_observe(&mut gateway, &mut broker).await;
    for to in ["newcomer", bobs] {
        assert_eq!(send(to, "while it is gone").await, no_agent_at(to));
    }

    with_newcomer();
    reconcile_to_observe(&mut gateway, &mut broker).await;
    for (to, person) in [("newcomer", "alice"), (bobs, "bob")] {
        assert_eq!(send(to, "after").await, stored_for(to));
        let mail = post.list(("newcomer", person)).await;
        let subjects = mail.iter().map(|mail| mail["subject"].as_str().unwrap());
        assert_eq!(subjects.collect::<Vec<_>>(), ["before", "after"]);
    }
}

#[test]
fn the_openapi_document_describes_the_five_mail_routes() {
    let paths = openapi()["paths"].clone();
    for (method, path, operation) in [
        ("get", "/v1/mail", "listMail"),
        ("post", "/v1/mail/who", "listReachableMailboxes"),
        ("post", "/v1/mail/read/{id}", "readMail"),
        ("post", "/v1/mail/send/{agent}", "sendMail"),
        (
            "post",
            "/v1/mail/send-across/{agent}@{person}",
            "sendMailAcross",
        ),
    ] {
        assert_eq!(paths[path][method]["operationId"], operation);
    }
    let listed =
        &paths["/v1/mail"]["get"]["responses"]["200"]["content"]["application/json"]["schema"];
    let fields = listed["items"]["properties"].as_object().unwrap();
    assert_eq!(
        fields.keys().collect::<Vec<_>>(),
        ["id", "from", "sent", "subject"]
    );
    let who = &paths["/v1/mail/who"]["post"];
    let asked = &who["requestBody"]["content"]["application/json"]["schema"];
    for send in ["samePerson", "across"] {
        let fields = asked["properties"][send]["properties"].as_object().unwrap();
        assert_eq!(
            fields.keys().collect::<Vec<_>>(),
            ["capability", "method", "url", "headers", "body"]
        );
    }
    let fields = &who["responses"]["200"]["content"]["application/json"]["schema"]["items"];
    assert_eq!(
        fields["properties"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["to", "about"]
    );
}

#[tokio::test]
async fn who_answers_only_a_live_call_and_never_guesses() {
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    let (_, without_a_broker) = crate::children::tests::idle();
    let post = Post::serving(
        named().await,
        MailRoom::idle(),
        (Arc::clone(&fixture.live), without_a_broker),
    )
    .await;
    let claim = crate::children::tests::claim(
        "writer",
        dekopon_broker_protocol::ChatTransportKind::Local,
        crate::children::tests::direct("second"),
        None,
    );
    let tree = fixture.tree(std::time::Duration::from_secs(5));
    let parent = fixture.register(&claim, &tree);
    let live = Scope {
        provider: Some("mail".parse().unwrap()),
        ..crate::children::tests::scope_of(&claim, "alice", &parent.invocation)
    };
    let ask = |scope: Scope, body: String| {
        let post = &post;
        async move {
            post.call_in(
                &scope,
                MAIL_WHO_OPERATION,
                (Method::POST, MAIL_WHO_PATH),
                &body,
            )
            .await
        }
    };
    let sends = |body: &str| {
        let send = json!({
            "capability": "mail.send", "method": "POST",
            "url": "https://mail.example/{agent}", "body": body,
        });
        json!({"samePerson": send, "across": send})
    };
    let good = sends("hello").to_string();

    let unchecked = "who you can write to could not be checked; try again later";
    assert_eq!(
        ask(live.clone(), good.clone()).await,
        (503, unchecked.to_owned())
    );
    let unnamed = Scope {
        provider: None,
        ..live.clone()
    };
    assert_eq!(
        ask(unnamed, good.clone()).await,
        (503, unchecked.to_owned())
    );
    for ended in [
        Scope {
            invocation: "ended".parse().unwrap(),
            ..live.clone()
        },
        Scope {
            principal: "bob".parse().unwrap(),
            ..live.clone()
        },
    ] {
        assert_eq!(
            ask(ended, good.clone()).await,
            (
                404,
                "ask who you can write to from a turn or a job".to_owned()
            )
        );
    }
    let mut foreign = sends("hello");
    foreign["samePerson"]["provider"] = json!("mail");
    for body in ["{}".to_owned(), foreign.to_string()] {
        assert_eq!(
            ask(live.clone(), body).await,
            (
                400,
                r#"send {"samePerson": request, "across": request}, each {"capability", "method", "url", "headers", "body"}"#.to_owned()
            )
        );
    }
    let mut large = sends("hello");
    large["samePerson"]["body"] = json!("{from}".repeat(1400));
    assert_eq!(
        ask(live, large.to_string()).await,
        (
            400,
            "a request is over 16384 bytes with its names filled in; shorten it".to_owned()
        )
    );
}
