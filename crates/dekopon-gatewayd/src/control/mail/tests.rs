use axum::{
    Router,
    http::{Method, header::AUTHORIZATION},
};
use dekopon_broker_protocol::gateway_control::{
    ConfirmedKey, MAIL_PATH, MAIL_WHO_OPERATION, MAIL_WHO_PATH, MESSAGE_OPERATION,
};
use serde_json::Value;
use sha2::Digest as _;

use crate::{
    calls::LiveCalls,
    children::Children,
    control::{
        openapi, router,
        tests::{AUDIENCE, routes, scope, signing_fixture, stores},
    },
    gateway::CurrentGeneration,
    routes::RoutingTable,
    session::MailRoom,
    store::{DurableSettings, DurableStore, LegacyInputs, MailStore, SyncMode},
};

use super::*;

const NO_SUCH_MAIL: &str =
    "there is no mail by that number in this mailbox; list the unread mail for its numbers";

struct Post {
    router: Router,
    signer: ConfirmedKey,
    room: MailRoom,
    generation: CurrentGeneration,
    _keys: tempfile::TempDir,
}

impl Post {
    async fn over(store: MailStore) -> Self {
        Self::serving(store, crate::children::tests::idle()).await
    }

    async fn serving(store: MailStore, calls: (Arc<LiveCalls>, Arc<Children>)) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (signer, verifier) = signing_fixture(directory.path(), AUDIENCE).await;
        let room = MailRoom::over(store);
        let generation = routes().await;
        let router = router(
            generation.clone(),
            verifier,
            stores(None),
            room.clone(),
            calls,
        );
        Self {
            router,
            signer,
            room,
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

    fn open(&self, (agent, principal): (&str, &str)) {
        let address = MailAddress {
            agent: agent.parse().unwrap(),
            principal: principal.parse().unwrap(),
        };
        assert!(self.room.store.opened(&address).unwrap().is_none());
    }
}

const WRITER: (&str, &str) = ("writer", "alice");
const REVIEWER: (&str, &str) = ("reviewer", "alice");
const BOBS: (&str, &str) = ("reviewer", "bob");

fn stored_for(name: &str) -> (u16, String) {
    (200, format!("stored for {name}"))
}

async fn conforms(post: &Post) {
    for reader in [WRITER, REVIEWER, BOBS] {
        post.open(reader);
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
        (
            404,
            "nobody reads mail at nobody, so nothing was stored; check the name, or have that agent run once where it may read mail".to_owned()
        )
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
    let acquired = DurableStore::acquire(&settings, &LegacyInputs::default()).unwrap();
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
    post.open(REVIEWER);
    post.open(BOBS);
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

#[tokio::test]
async fn an_agent_taken_out_of_the_configuration_gets_no_mail_until_it_is_back() {
    let post = Post::over(MailStore::at_boot(None).unwrap()).await;
    let configured = Arc::clone(&post.generation.load().routes);
    let sends = [("reviewer", REVIEWER), ("reviewer@bob", BOBS)];
    for (to, reader) in sends {
        post.open(reader);
        assert_eq!(post.send(WRITER, to, "before").await, stored_for(to));
    }

    post.generation
        .replace_routes_for_test(Arc::new(RoutingTable::default()));
    for (to, _) in sends {
        assert_eq!(
            post.send(WRITER, to, "while it is gone").await,
            (
                404,
                format!(
                    "nobody reads mail at {to}, so nothing was stored; check the name, or have that agent run once where it may read mail"
                )
            )
        );
    }

    post.generation.replace_routes_for_test(configured);
    for (to, reader) in sends {
        assert_eq!(post.send(WRITER, to, "after").await, stored_for(to));
        let subjects = post
            .list(reader)
            .await
            .iter()
            .map(|mail| mail["subject"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(subjects, ["before", "after"]);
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
        MailStore::at_boot(None).unwrap(),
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
    let parent = fixture.register(&claim, &tree, None);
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

    post.open(WRITER);
    assert_eq!(
        ask(live.clone(), good.clone()).await,
        (200, "[]".to_owned())
    );
    post.open(REVIEWER);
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
