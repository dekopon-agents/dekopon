use super::*;
use crate::{
    calls::LiveCalls,
    children::{
        Children,
        tests::{SUBJECT, direct, route, routes},
    },
    control::tests::{ISSUER, RSA_FIXTURE, key_list, stores, verifier},
    gateway::CurrentGeneration,
    session::{MailRoom, run_session_serving},
    store::MailAddress,
};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header::AUTHORIZATION},
    middleware,
    response::{IntoResponse as _, Response},
};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use dekopon_agent::arrival::MailId;
use dekopon_broker_protocol::gateway_control::{
    MAIL_READ_OPERATION, MAIL_READ_PATH, MAIL_SEND_ACROSS_OPERATION, MAIL_SEND_ACROSS_PATH,
    MAIL_SEND_OPERATION, MAIL_SEND_PATH, MAIL_WHO_OPERATION, MAIL_WHO_PATH,
};
use dekopon_model_proxy::tls::{Listener, server_only_config};
use dekopon_test_support::shutdown_on;
use std::collections::BTreeSet;

const FETCH: &str = "http-probe.fetch";
const WHO: &str = "drn:secret:control/who";
const READ: &str = "drn:secret:control/read";
const SAME: &str = "drn:secret:control/send";
const ACROSS: &str = "drn:secret:control/send-across";
const SERVER: &str = "drn:secret:mail/server";
const SERVER_PATH: &str = "/messages";
const ANYONE: &str = "true";

const OWN: [&str; 2] = ["helper", "reviewer"];
const THEIRS: [&str; 3] = ["helper@bob", "reviewer@bob", "writer@bob"];

#[derive(Clone, Copy)]
enum Store {
    Gateway,
    Server,
}

type Answer = (StatusCode, Vec<u8>);
type Token = (String, Option<String>);

struct Rig {
    root: PathBuf,
    broker: ResolvedBroker,
    room: MailRoom,
    calls: Arc<LiveCalls>,
    children: Arc<Children>,
    generation: CurrentGeneration,
    routes: Arc<crate::routes::RoutingTable>,
    gateway: String,
    server: String,
    answers: Arc<Mutex<Vec<Answer>>>,
    tokens: Arc<Mutex<BTreeSet<Token>>>,
    delivered: Arc<Mutex<Vec<String>>>,
    _stops: [tokio::sync::oneshot::Sender<()>; 2],
    stop_broker: tokio::sync::oneshot::Sender<()>,
    broker_task: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

fn write(root: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = root.join(name);
    publish_file(&path, bytes);
    path
}

fn policy(fence: &str, extra: &str) -> String {
    format!(
        r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("fetch") permit(principal, action == Dekopon::Action::"{FETCH}", resource);
        @id("token") permit(principal, action == Dekopon::Action::"secret.use", resource);
        @id("fence") forbid(principal, action == Dekopon::Action::"{FETCH}", resource)
            when {{ context has request }}
            unless {{ context.request.url.path == "{MAIL_WHO_PATH}" || ({fence}) }};
        {extra}
    "#
    )
}

fn only_path(path: &str) -> String {
    format!(r#"context.request.url.path == "{path}""#)
}

fn config(root: &Path, gateway: &str, server: &str, defaults: &[&str]) -> Value {
    let signed = |drn: &str, operation: &str, path: &str| {
        json!({
            "drn": drn,
            "source": {
                "kind": "signedJwt", "privateKey": root.join("signing.pem"),
                "iss": ISSUER, "jwksUri": root.join("jwks.json"),
            },
            "destinations": [gateway],
            "bindings": [{
                "id": operation, "operation": operation, "capabilities": [FETCH],
                "sink": "httpBearer", "allowedHosts": [gateway], "allowedMethods": ["POST"],
                "allowedPaths": [{"match": "segmentPrefix", "path": path}],
            }],
        })
    };
    let secrets = json!({
        "apiVersion": dekopon_brokerd::SECRET_MAP_API_VERSION,
        "mapRevision": "mail-fixture",
        "secrets": [
            signed(WHO, MAIL_WHO_OPERATION, MAIL_WHO_PATH),
            signed(READ, MAIL_READ_OPERATION, MAIL_READ_PATH),
            signed(SAME, MAIL_SEND_OPERATION, MAIL_SEND_PATH),
            signed(ACROSS, MAIL_SEND_ACROSS_OPERATION, MAIL_SEND_ACROSS_PATH),
            {
                "drn": SERVER,
                "source": {"kind": "secureFile", "path": write(root, "server-token", b"mail-server-fixture-bearer")},
                "destinations": [server],
                "bindings": [{
                    "id": "server", "capabilities": [FETCH], "sink": "httpBearer",
                    "allowedHosts": [server], "allowedMethods": ["POST"],
                    "allowedPaths": [{"match": "exact", "path": SERVER_PATH}],
                }],
            },
        ],
    });
    json!({
        "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
        "socketPath": root.join("broker.sock"),
        "policiesPath": root.join("policies.cedar"),
        "identities": [{"uid": crate::current_uid(), "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {"namespaces": ["drn:slack:*:*:*"]}}],
        "providers": [private_provider(root, "http-probe-provider.wasm"), private_provider(root, "gateway-actions-provider.wasm")],
        "secretMapPath": write(root, "secrets.json", &serde_json::to_vec(&secrets).unwrap()),
        "principals": {
            "alice": {"subjects": [SUBJECT]},
            "bob": {"subjects": ["drn:slack:user:t0123abc:u0bob"]},
            "team": {"subjects": ["drn:slack:channel:t0123abc:c0team"]},
        },
        "agents": {"reviewer": {"credentials": {"http-probe": {"default": [READ]}}}, "writer": {"credentials": {"http-probe": {
            "default": defaults, "pick": [WHO],
        }}}},
        "http": {"nonPublicHttps": [gateway, server], "extraCABundles": [root.join("cert.pem")]},
        "capabilities": {"http-probe": {
            "constraints": {"timeoutMs": 30000, "http": {
                "allowedHosts": [gateway, server], "allowedMethods": ["POST"], "maxRequests": 1,
                "maxRequestBytes": 16384, "maxResponseBytes": 65536,
            }},
            "capabilities": {(FETCH): {}},
        }},
    })
}

async fn listener(root: &Path) -> (Listener, String) {
    let listener = Listener::bind_server(
        "127.0.0.1:0".parse().unwrap(),
        server_only_config(&root.join("cert.pem"), &root.join("key.pem")).unwrap(),
    )
    .await
    .unwrap();
    let authority = format!("localhost:{}", listener.local_addr().unwrap().port());
    (listener, authority)
}

fn address(name: &str) -> MailAddress {
    let (agent, person) = name.split_once('@').unwrap_or((name, "alice"));
    MailAddress {
        agent: agent.parse().unwrap(),
        principal: person.parse().unwrap(),
    }
}

impl Rig {
    async fn new(defaults: &[&str], policy: &str) -> Self {
        let directory = temporary();
        let root = directory.path().canonicalize().unwrap();
        let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        write(&root, "cert.pem", tls.cert.pem().as_bytes());
        write(&root, "key.pem", tls.signing_key.serialize_pem().as_bytes());
        write(&root, "signing.pem", RSA_FIXTURE);
        let jwks = key_list(&root);
        let (gateway_listener, gateway) = listener(&root).await;
        let (server_listener, server) = listener(&root).await;
        let (stop_broker, stopped) = tokio::sync::oneshot::channel();
        write(&root, "policies.cedar", policy.as_bytes());
        let broker = config(&root, &gateway, &server, defaults);
        let config_path = write(&root, "broker.json", &serde_json::to_vec(&broker).unwrap());
        let (broker, broker_task) =
            serve_chat_broker(config_path, root.join("broker.sock"), stopped).await;

        let runner = runner(broker.clone(), ModelScript::forbidden(), 1);
        let calls = Arc::new(LiveCalls::default());
        let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
        let room = MailRoom::idle();
        let routes = routes().await;
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        let observed = children.client().unwrap().observe_generation().await;
        generation.replace_people_for_test(observed.unwrap().people);
        let answers = Arc::new(Mutex::new(Vec::new()));
        let answered = Arc::clone(&answers);
        let tokens = Arc::new(Mutex::new(BTreeSet::new()));
        let seen = Arc::clone(&tokens);
        let app = crate::control::router(
            generation.clone(),
            verifier(&jwks, &format!("https://{gateway}")),
            stores(None),
            room.clone(),
            (Arc::clone(&calls), Arc::clone(&children)),
        )
        .layer(middleware::from_fn(
            move |request: Request<Body>, next: middleware::Next| {
                let answered = Arc::clone(&answered);
                seen.lock().extend(operation_and_provider(&request));
                async move {
                    let asked = request.uri().path() == MAIL_WHO_PATH;
                    let (parts, body) = next.run(request).await.into_parts();
                    let body = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
                    if asked {
                        answered.lock().push((parts.status, body.to_vec()));
                    }
                    Response::from_parts(parts, Body::from(body))
                }
            },
        ));
        let delivered = Arc::new(Mutex::new(Vec::new()));
        let stored = Arc::clone(&delivered);
        let mail_server = Router::new().fallback(move |request: Request<Body>| {
            let stored = Arc::clone(&stored);
            async move {
                if request
                    .headers()
                    .get(AUTHORIZATION)
                    .is_none_or(|token| token != "Bearer mail-server-fixture-bearer")
                {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                let body = axum::body::to_bytes(request.into_body(), 64 * 1024)
                    .await
                    .unwrap();
                let mail: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(mail["from"], "writer@alice");
                stored.lock().push(mail["to"].as_str().unwrap().to_owned());
                StatusCode::OK.into_response()
            }
        });
        let stops =
            [(gateway_listener, app), (server_listener, mail_server)].map(|(listener, app)| {
                let (stop, stopped) = tokio::sync::oneshot::channel();
                tokio::spawn(listener.serve(app, 16, shutdown_on(stopped)));
                stop
            });
        Self {
            root,
            broker,
            room,
            calls,
            children,
            generation,
            routes,
            gateway,
            server,
            answers,
            tokens,
            delivered,
            _stops: stops,
            stop_broker,
            broker_task,
            _directory: directory,
        }
    }

    async fn reload(&self, policy: &str) {
        let client = self.children.client().unwrap();
        let active = client.observe_generation().await.unwrap();
        write(&self.root, "policies.cedar", policy.as_bytes());
        broker_polled(&client, |observed| observed.digest != active.digest).await;
    }

    async fn run(&self, script: &str) -> String {
        self.run_as("writer", script).await
    }

    async fn run_as(&self, agent: &str, script: &str) -> String {
        let models = ModelScript::new([script_call(script), answer("Done.")]);
        let runner = runner(self.broker.clone(), Arc::clone(&models), 1);
        let mut inbound = message_from(SUBJECT, "Who can you write to?");
        inbound.conversation = direct("second");
        let mut bound = route(&self.routes, agent);
        bound.limits.max_capability_calls = 20;
        run_session_serving(
            Arc::clone(&runner),
            bound,
            (inbound, Default::default()),
            Arc::new(RecordingDriver::default()),
            self.generation.load().serving(Some(&self.calls)),
            |_, _| None,
        )
        .await;
        runner.thread_owner.drain().await;
        tool_message(&models, 1)
    }

    fn sends(&self, store: Store) -> [(String, &'static str); 2] {
        match store {
            Store::Gateway => [
                format!("https://{}{MAIL_SEND_PATH}/{{agent}}", self.gateway),
                format!(
                    "https://{}{MAIL_SEND_ACROSS_PATH}/{{agent}}@{{person}}",
                    self.gateway
                ),
            ]
            .map(|url| (url, r#"{"text":"{agent}, this is {from}."}"#)),
            Store::Server => [(); 2].map(|()| {
                (
                    format!("https://{}{SERVER_PATH}", self.server),
                    r#"{"to":"{agent}@{person}","from":"{from}"}"#,
                )
            }),
        }
    }

    fn question(&self, store: Store, capability: &str) -> Value {
        let [same, across] = self.sends(store).map(|(url, body)| {
            json!({
                "capability": capability, "method": "POST", "url": url,
                "headers": {"content-type": "application/json"}, "body": body,
            })
        });
        json!({"samePerson": same, "across": across})
    }

    async fn ask(&self, question: &Value) -> (u16, String) {
        let output = self
            .run(&fetch(
                &format!("https://{}{MAIL_WHO_PATH}", self.gateway),
                &question.to_string(),
                &format!("--bearer {WHO}"),
            ))
            .await;
        let answer = self.answers.lock().pop();
        let (status, body) = answer.unwrap_or_else(|| panic!("never asked: {output}"));
        (status.as_u16(), String::from_utf8(body).unwrap())
    }

    async fn who(&self, store: Store) -> Vec<Value> {
        let (status, body) = self.ask(&self.question(store, FETCH)).await;
        assert_eq!(status, 200, "{body}");
        serde_json::from_str(&body).unwrap()
    }

    async fn reached_by_sending(&self, store: Store) -> (BTreeSet<String>, String) {
        let [same, across] = self.sends(store);
        let script = OWN
            .iter()
            .map(|name| (name, &same))
            .chain(THEIRS.iter().map(|name| (name, &across)))
            .map(|(name, (url, body))| {
                let to = address(name);
                let fill = |template: &str| {
                    template
                        .replace("{agent}", to.agent.as_str())
                        .replace("{person}", to.principal.as_str())
                        .replace("{from}", "writer@alice")
                };
                fetch(&fill(url), &fill(body), "")
            })
            .collect::<Vec<_>>()
            .join("; ");
        let output = self.run(&script).await;
        let reached = match store {
            Store::Gateway => OWN
                .iter()
                .chain(&THEIRS)
                .filter(|name| {
                    let reader = address(name);
                    let unread =
                        serde_json::to_value(self.room.store.list(&reader).unwrap()).unwrap();
                    let unread = unread.as_array().unwrap();
                    for mail in unread {
                        assert_eq!(mail["from"], sender_of(&reader));
                        let id = MailId::new(mail["id"].as_str().unwrap().parse().unwrap());
                        self.room.store.read(&reader, id).unwrap().unwrap();
                    }
                    !unread.is_empty()
                })
                .map(|name| (*name).to_owned())
                .collect(),
            Store::Server => self
                .delivered
                .lock()
                .drain(..)
                .map(|to| to.trim_end_matches("@alice").to_owned())
                .collect(),
        };
        (reached, output)
    }

    async fn agrees(&self, store: Store, expected: &[&str]) {
        let listed = self.who(store).await;
        let names = listed
            .iter()
            .map(|entry| entry["to"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, expected);
        let (reached, output) = self.reached_by_sending(store).await;
        assert_eq!(
            reached,
            expected.iter().map(|name| (*name).to_owned()).collect(),
            "{output}"
        );
    }

    async fn finish(self) {
        self.stop_broker.send(()).unwrap();
        self.broker_task.await.unwrap();
    }
}

fn operation_and_provider(request: &Request<Body>) -> Option<Token> {
    let token = request.headers().get(AUTHORIZATION)?.to_str().unwrap();
    let claims = token.split('.').nth(1).unwrap();
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(claims).unwrap()).unwrap();
    let provider = claims["scope"].get("provider");
    Some((
        claims["operation"].as_str().unwrap().to_owned(),
        provider.map(|provider| provider.as_str().unwrap().to_owned()),
    ))
}

fn sender_of(reader: &MailAddress) -> &'static str {
    if reader.principal.as_str() == "alice" {
        "writer"
    } else {
        "writer@alice"
    }
}

fn fetch(url: &str, body: &str, credential: &str) -> String {
    format!(
        "httpprobe fetch --uri '{url}' --method POST --header content-type application/json {credential} --body '{body}'"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn the_list_is_the_pair_the_fence_names_and_follows_a_reload() {
    let rig = Rig::new(&[SAME], &policy(&only_path("/v1/mail/send/reviewer"), "")).await;
    assert_eq!(
        rig.who(Store::Gateway).await,
        [json!({"to": "reviewer", "about": "Reviews things"})]
    );
    rig.agrees(Store::Gateway, &["reviewer"]).await;

    rig.reload(&policy(&only_path("/v1/mail/send/helper"), ""))
        .await;
    assert_eq!(
        rig.who(Store::Gateway).await,
        [json!({"to": "helper", "about": "Helps out"})]
    );
    rig.agrees(Store::Gateway, &["helper"]).await;
    assert_eq!(
        *rig.tokens.lock(),
        BTreeSet::from([
            (MAIL_SEND_OPERATION.to_owned(), None),
            (MAIL_WHO_OPERATION.to_owned(), Some("http-probe".to_owned())),
        ])
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_reaches_only_the_paths_its_binding_covers_until_a_forbid_stops_it() {
    let rig = Rig::new(&[SAME], &policy(ANYONE, "")).await;
    rig.agrees(Store::Gateway, &OWN).await;
    rig.agrees(Store::Server, &[]).await;
    rig.reload(&policy(
        ANYONE,
        &format!(
            r#"@id("stopped") forbid(principal, action == Dekopon::Action::"secret.use",
                resource == Dekopon::Secret::"{SAME}");"#
        ),
    ))
    .await;
    rig.agrees(Store::Gateway, &[]).await;
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mail_across_people_is_listed_with_the_persons_name() {
    let rig = Rig::new(&[ACROSS], &policy(ANYONE, "")).await;
    rig.agrees(Store::Gateway, &THEIRS).await;
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_that_lists_no_sending_token_gets_an_empty_list() {
    let rig = Rig::new(&[], &policy(ANYONE, "")).await;
    assert_eq!(
        rig.ask(&rig.question(Store::Gateway, FETCH)).await,
        (200, "[]".to_owned())
    );
    for (store, told) in [
        (
            Store::Gateway,
            format!(
                "is outside {WHO}, the login used when you name none. \
                 No login you hold for this command covers it."
            ),
        ),
        (
            Store::Server,
            format!("this command's login isn't set up here for {}", rig.server),
        ),
    ] {
        rig.agrees(store, &[]).await;
        let (_, output) = rig.reached_by_sending(store).await;
        assert_eq!(output.matches(&told).count(), 5, "{output}");
    }
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_checks_each_request_against_the_default_login_for_its_host() {
    let rig = Rig::new(&[SAME, SERVER], &policy(ANYONE, "")).await;
    let everyone = [
        "helper",
        "reviewer",
        "helper@bob",
        "reviewer@bob",
        "writer@bob",
    ];
    rig.agrees(Store::Gateway, &OWN).await;
    rig.agrees(Store::Server, &everyone).await;
    rig.reload(&policy(
        ANYONE,
        &format!(
            r#"@id("stopped") forbid(principal, action == Dekopon::Action::"secret.use",
                resource == Dekopon::Secret::"{SAME}");"#
        ),
    ))
    .await;
    rig.agrees(Store::Gateway, &[]).await;
    rig.agrees(Store::Server, &everyone).await;
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mail_servers_recipients_in_the_body_are_listed_as_a_send_reaches_them() {
    let rig = Rig::new(&[SERVER], &policy(ANYONE, "")).await;
    rig.agrees(
        Store::Server,
        &[
            "helper",
            "reviewer",
            "helper@bob",
            "reviewer@bob",
            "writer@bob",
        ],
    )
    .await;
    rig.reload(&policy(
        r#"context.request.body has to && ["reviewer@bob", "helper@alice"].contains(context.request.body.to)"#,
        "",
    ))
    .await;
    rig.agrees(Store::Server, &["helper", "reviewer@bob"]).await;

    const EXTRA: usize = 2 * dekopon_broker_protocol::SendQuestion::MAX_REQUESTS + 2;
    let extra = (0..EXTRA).map(|extra| format!("extra-{extra}"));
    let people = ["alice".to_owned(), "bob".to_owned()].into_iter();
    rig.generation.replace_people_for_test(
        people
            .chain(extra)
            .map(|person| person.parse().unwrap())
            .collect(),
    );
    rig.reload(&policy(ANYONE, "")).await;
    let listed = rig.who(Store::Server).await;
    assert_eq!(listed.len(), 3 * EXTRA + 5);
    assert!(listed.contains(&json!({"to": "helper@extra-0", "about": "Helps out"})));
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_about_another_providers_capability_is_refused_without_saying_it_exists() {
    let rig = Rig::new(&[SAME], &policy(ANYONE, "")).await;
    for capability in ["gateway-actions.ask", "nobody.has-this"] {
        assert_eq!(
            rig.ask(&rig.question(Store::Gateway, capability)).await,
            (
                403,
                "a provider may ask only about its own capabilities".to_owned()
            )
        );
    }
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_token_passes_only_for_a_claim_from_a_real_chat() {
    let rig = Rig::new(&[SAME], &policy(ANYONE, "")).await;
    let chat = crate::children::tests::claim(
        "writer",
        dekopon_broker_protocol::ChatTransportKind::Slack,
        Conversation {
            container: Some("t0123abc".to_owned()),
            ..direct("d0123abc")
        },
        None,
    );
    let mut smoke = crate::children::tests::claim(
        "writer",
        dekopon_broker_protocol::ChatTransportKind::Local,
        direct("console-smoke"),
        None,
    );
    smoke.scope.as_mut().unwrap().transport = "console-smoke".parse().unwrap();
    let mut no_chat = chat.clone();
    no_chat.scope = None;
    for (claim, passes) in [(chat, true), (smoke, false), (no_chat, false)] {
        let answer = rig
            .children
            .client()
            .unwrap()
            .would_pass(
                &claim,
                dekopon_agent::IdSequence::for_session().trace_parent(),
                "asking".parse().unwrap(),
                dekopon_broker_protocol::SendQuestion {
                    provider: "http-probe".parse().unwrap(),
                    capability: FETCH.parse().unwrap(),
                    requests: vec![dekopon_broker_protocol::AskedRequest {
                        method: "POST".to_owned(),
                        url: format!("https://{}{MAIL_SEND_PATH}/reviewer", rig.gateway),
                        headers: BTreeMap::from([(
                            "content-type".to_owned(),
                            "application/json".to_owned(),
                        )]),
                        body: r#"{"text":"hello"}"#.to_owned(),
                    }],
                },
            )
            .await
            .unwrap();
        assert_eq!(answer, [passes], "{claim:?}");
    }
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marked_ferry_fact_reaches_the_other_agents_listing_and_read_under_its_own_grant() {
    let rig = Rig::new(&[SAME], &policy(ANYONE, "")).await;
    let mark = "Unregistered GitHub writer Nemi, information only. The ferry left at nine.";
    let body = json!({"text":format!("{mark}\nSource: issue 17")});
    let send = fetch(
        &format!("https://{}{MAIL_SEND_PATH}/reviewer", rig.gateway),
        &body.to_string(),
        "",
    );
    rig.run(&send).await;
    let reader = address("reviewer");
    let list = serde_json::to_value(rig.room.store.list(&reader).unwrap()).unwrap();
    assert_eq!(list[0]["subject"], mark);
    let id = list[0]["id"].as_str().unwrap();
    let read = fetch(
        &format!("https://{}{MAIL_READ_PATH}/{id}", rig.gateway),
        "{}",
        "",
    );
    let denied = rig.run(&read).await;
    assert!(!denied.contains(mark));
    let input = rig.run_as("reviewer", &read).await;
    assert!(
        input.contains(mark) && input.contains("issue 17"),
        "{input}"
    );
    assert!(rig.room.store.list(&reader).unwrap().is_empty());
    assert!(!rig.run_as("reviewer", &send).await.contains(mark));
    assert!(rig.room.store.list(&reader).unwrap().is_empty());
    rig.finish().await;
}
