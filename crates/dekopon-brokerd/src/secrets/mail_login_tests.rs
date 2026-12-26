use std::{collections::BTreeSet, io::Read as _, path::Path};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog,
    ConstraintSet, IdentityDirectory, PolicyEngine, PolicyWorld, SignedLogin,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry, Streams, asset::AssetInputs};
use dekopon_broker_protocol::{
    AskedRequest, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind,
    InvocationRequest, SendQuestion, Trigger,
    gateway_control::{
        RequestBody, Scope, Verifier,
        jwks::{Location, PublishedKeys},
    },
};
use dekopon_capability::{
    EffectKind, ExecutionConstraints, HttpConstraints, InvocationOutcome, InvocationResult,
};
use dekopon_core::{Actor, AttestedSubject, PrincipalId, RiskLevel, Subject};
use dekopon_http_host::{Response, test_transport::Transport};
use dekopon_test_support::provider_fixture;
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use serde_json::{Value, json};

use super::{
    MapResolver, Minted, SecretMapError, load, load_with_bytes,
    signed_jwt_tests::{KEY, published},
    tests::write,
};
use crate::{
    github_app::GithubAppKey,
    token_issuer::{HttpIssuer, Issuer, SignedJwtConfigError},
};

const SERVER: &str = "mail.example.test";
const OTHER_SERVER: &str = "other.example.test";
const ISSUER: &str = "https://broker.example/identity";
const MAIL: &str = "drn:secret:mail/server";
const GATEWAY: &str = "drn:secret:gateway/assertion";
const OTHER: &str = "drn:secret:other/token";
const FETCH: &str = "http-probe.fetch";
const LONG_AGENT_BYTES: usize = 65;

fn people() -> [(PrincipalId, Subject); 3] {
    ["alice", "bob", "carol.smith"].map(|name| {
        let user = name.replace('.', "");
        (
            name.parse().unwrap(),
            format!("drn:slack:user:t0123abc:{user}").parse().unwrap(),
        )
    })
}

fn long_agent() -> String {
    "a".repeat(LONG_AGENT_BYTES)
}

fn secret_map(key: &Path) -> Value {
    let source = |more: Value| {
        let mut source = json!({
            "kind": "signedJwt", "privateKey": key, "iss": ISSUER,
            "jwksUri": key.with_extension("json"),
        });
        source
            .as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        source
    };
    json!({
        "apiVersion": super::SECRET_MAP_API_VERSION,
        "mapRevision": "mail",
        "secrets": [
            {
                "drn": MAIL,
                "source": source(json!({"mailDomain": "agents.example"})),
                "destinations": [SERVER],
                "bindings": [{
                    "id": "mail", "capabilities": [FETCH], "sink": "httpBearer",
                    "allowedHosts": [SERVER], "allowedMethods": ["GET", "POST"],
                    "allowedPaths": [
                        {"match": "exact", "path": "/jmap/session"},
                        {"match": "exact", "path": "/jmap"},
                    ],
                    "maxInjections": 3,
                }],
            },
            {
                "drn": GATEWAY,
                "source": source(json!({})),
                "destinations": ["gateway.example"],
                "bindings": [{
                    "id": "spawn", "operation": "agent.spawn",
                    "capabilities": ["gateway-control.agent.spawn"], "sink": "httpBearer",
                    "allowedHosts": ["gateway.example"], "allowedMethods": ["POST"],
                    "allowedPaths": [{"match": "segmentPrefix", "path": "/v1/subagents"}],
                }],
            },
        ],
    })
}

async fn write_map(directory: &Path, change: impl FnOnce(&mut Value)) -> std::path::PathBuf {
    let key = directory.join("signing-key.pem");
    write(&key, KEY).await;
    write(
        &key.with_extension("json"),
        published().1.to_string().as_bytes(),
    )
    .await;
    let mut document = secret_map(&key);
    change(&mut document);
    let map = directory.join("map.json");
    write(&map, document.to_string().as_bytes()).await;
    map
}

fn issuer<'a>(resolver: &'a MapResolver, secret: &str) -> &'a HttpIssuer {
    let Some(Minted::SignedJwt(Issuer::Http(issuer))) =
        resolver.entries[&secret.parse().unwrap()].minted.as_deref()
    else {
        panic!("expected an issuer of HTTP logins")
    };
    issuer
}

struct Rig {
    broker: Broker,
    transport: Transport,
    gateway: AuthenticatedContext,
    _directory: tempfile::TempDir,
}

impl Rig {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let other = directory.path().join("other");
        write(&other, b"fixture-other-server-token").await;
        let map = write_map(directory.path(), |document| {
            document["secrets"][1] = json!({
                "drn": OTHER,
                "source": {"kind": "secureFile", "path": other},
                "destinations": [OTHER_SERVER],
                "bindings": [{
                    "id": "other", "capabilities": [FETCH], "sink": "httpBearer",
                    "allowedHosts": [OTHER_SERVER], "allowedMethods": ["GET"],
                    "allowedPaths": [{"match": "exact", "path": "/"}],
                }],
            });
        })
        .await;
        let catalog = load(&map, crate::current_uid()).await.unwrap();
        let answer = Response {
            status: 200,
            headers: Vec::new(),
            body: b"{}".to_vec(),
        };
        let transport = Transport::api_only((SERVER.to_owned(), vec![answer; 16]), 16);
        let registry = BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .unwrap()
        .with_test_http_transport(transport.clone());
        let world = PolicyWorld::new(
            people().map(|(person, _)| person),
            [(FETCH.parse().unwrap(), "http-probe".parse().unwrap())],
        )
        .unwrap()
        .with_secrets(catalog.drns().cloned());
        let policy = PolicyEngine::new(
            r#"@id("anything") permit(principal, action, resource);"#,
            &world,
        )
        .unwrap();
        let constraints = ConstraintCatalog::new([(
            FETCH.parse().unwrap(),
            ConstraintSet {
                egress_profile: None,
                provider: "http-probe".parse().unwrap(),
                effect: EffectKind::ReadOnly,
                risk: RiskLevel::Low,
                constraints: ExecutionConstraints {
                    http: Some(HttpConstraints {
                        allowed_hosts: vec![SERVER.to_owned(), OTHER_SERVER.to_owned()],
                        allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
                        max_requests: 3,
                        max_request_bytes: 64 * 1024,
                        max_response_bytes: 4096,
                        propagate_trace: false,
                        allow_plaintext_loopback: false,
                        request_templates: Vec::new(),
                        signed_download: None,
                    }),
                    ..ExecutionConstraints::default()
                },
            },
        )])
        .unwrap()
        .with_agent_credentials(
            serde_json::from_value(json!({
                "planner": {"http-probe": [MAIL]},
                "reviewer": {"http-probe": {"default": [MAIL, OTHER]}},
                (long_agent()): {"http-probe": [MAIL]},
            }))
            .unwrap(),
        );
        let broker = Broker::new(
            registry,
            "broker-test".parse().unwrap(),
            policy,
            constraints,
            IdentityDirectory::new(people().map(|(person, subject)| (subject, person))).unwrap(),
            BrokerLimits::default(),
        )
        .unwrap()
        .with_secret_catalog(catalog)
        .unwrap();
        let principal: PrincipalId = "gateway".parse().unwrap();
        let gateway = AuthenticatedContext::new(principal.clone(), Actor::Service { principal });
        Self {
            broker,
            transport,
            gateway: gateway.unwrap(),
            _directory: directory,
        }
    }

    async fn fetch(&self, caller: &Attestation, request: Value) -> InvocationResult {
        let grant = AttestorGrant { namespaces: None };
        let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let result = self
            .broker
            .invoke(
                &self.gateway,
                Some(&grant),
                Some(caller),
                InvocationRequest {
                    id: "mail-call".parse().unwrap(),
                    capability: FETCH.parse().unwrap(),
                    trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
                        .parse()
                        .unwrap(),
                    input: request,
                    memory: None,
                    secret_use: None,
                },
                AssetInputs {
                    streams: Some(Streams {
                        stdin: None,
                        stdout: host.into(),
                    }),
                    ..AssetInputs::default()
                },
            )
            .await
            .unwrap()
            .result;
        reader.read_to_end(&mut Vec::new()).unwrap();
        result
    }

    fn would_pass(&self, caller: &Attestation, body: &Value) -> bool {
        let answers = self.broker.would_pass(
            &self.gateway,
            Some(&AttestorGrant { namespaces: None }),
            caller,
            &"mail-question".parse().unwrap(),
            SendQuestion {
                provider: "http-probe".parse().unwrap(),
                capability: FETCH.parse().unwrap(),
                requests: vec![AskedRequest {
                    method: "POST".to_owned(),
                    url: format!("https://{SERVER}/jmap"),
                    headers: [("content-type".to_owned(), "application/json".to_owned())].into(),
                    body: body.to_string(),
                }],
            },
        );
        let answers = answers.unwrap();
        assert_eq!(answers.len(), 1);
        answers[0]
    }

    fn sent_token(&self, nth: usize) -> String {
        let requests = self.transport.requests();
        assert_eq!(requests.len(), nth + 1);
        let authorization = requests[nth]
            .sent
            .headers
            .iter()
            .filter(|header| header.name.eq_ignore_ascii_case("authorization"))
            .collect::<Vec<_>>();
        assert_eq!(authorization.len(), 1);
        std::str::from_utf8(&authorization[0].value)
            .unwrap()
            .strip_prefix("Bearer ")
            .unwrap()
            .to_owned()
    }
}

fn caller(agent: &str, person: usize) -> Attestation {
    let (_, subject) = people()[person].clone();
    let subjects = AttestedSubject::one(subject).unwrap();
    let scope = ChatScopeClaim {
        level: None,
        transport: "dev".parse().unwrap(),
        kind: ChatTransportKind::Slack,
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: Some("t0123abc".to_owned()),
            id: "d0123abc".to_owned(),
            thread: None,
        },
        trigger: Trigger::Message,
        delivery: None,
        participant: None,
        github: None,
    };
    Attestation::for_chat(subjects, agent.parse().unwrap(), scope)
        .bound_to("mail-call".parse().unwrap())
}

fn session() -> Value {
    json!({"uri": format!("https://{SERVER}/jmap/session")})
}

fn post(body: &Value) -> Value {
    json!({
        "uri": format!("https://{SERVER}/jmap"), "method": "POST", "body": body.to_string(),
        "headers": [{"name": "content-type", "value": "application/json"}],
    })
}

fn mail_from(from: &str, envelope: &str) -> Value {
    let to = "reviewer@bob.agents.example";
    json!({
        "using": ["urn:ietf:params:jmap:core", "urn:ietf:params:jmap:mail"],
        "methodCalls": [
            ["Email/set", {"accountId": "a", "create": {"draft": {
                "mailboxIds": {"d": true},
                "from": [{"email": from}],
                "to": [{"email": to}],
                "subject": "hello",
                "textBody": [{"partId": "text", "type": "text/plain"}],
                "bodyValues": {"text": {"value": "hello"}},
            }}}, "0"],
            ["EmailSubmission/set", {"accountId": "a", "create": {"send": {
                "emailId": "#draft", "identityId": "i",
                "envelope": {"mailFrom": {"email": envelope}, "rcptTo": [{"email": to}]},
            }}}, "1"],
        ],
    })
}

fn verified(token: &str) -> (String, String) {
    let (input, signature) = token.rsplit_once('.').unwrap();
    let key = GithubAppKey::from_pem(KEY).unwrap();
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key.public_key())
        .verify(
            input.as_bytes(),
            &URL_SAFE_NO_PAD.decode(signature).unwrap(),
        )
        .expect("the published key verifies the token");
    let (header, claims) = input.split_once('.').unwrap();
    let decode = |part| String::from_utf8(URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap();
    (decode(header), decode(claims))
}

fn claims(token: &str) -> Value {
    serde_json::from_str(&verified(token).1).unwrap()
}

#[tokio::test]
async fn a_mail_token_says_what_the_mail_server_accepts() {
    let rig = Rig::new().await;
    let result = rig.fetch(&caller("planner", 0), session()).await;
    assert_eq!(
        result.outcome,
        InvocationOutcome::Succeeded,
        "{:?}",
        result.detail
    );

    let (header, claims) = verified(&rig.sent_token(0));
    let header: Value = serde_json::from_str(&header).unwrap();
    let claims: Value = serde_json::from_str(&claims).unwrap();
    let iat = claims["iat"].as_u64().unwrap();
    let jti = claims["jti"].as_str().unwrap();
    assert_eq!(URL_SAFE_NO_PAD.decode(jti).unwrap().len(), 16);
    assert_eq!(
        header,
        json!({"alg": "RS256", "typ": "at+jwt", "kid": published().0})
    );
    assert_eq!(
        claims,
        json!({
            "iss": ISSUER,
            "sub": "drn:agent:planner",
            "aud": format!("https://{SERVER}"),
            "email": "planner@alice.agents.example",
            "client_id": "dekopon-broker",
            "scope": "urn:ietf:params:oauth:scope:mail",
            "iat": iat,
            "exp": iat + 15,
            "jti": jti,
        })
    );
}

#[tokio::test]
async fn two_agents_of_two_people_sign_in_as_four_addresses() {
    let rig = Rig::new().await;
    let mut addresses = BTreeSet::new();
    for (nth, (agent, person)) in [
        ("planner", 0),
        ("reviewer", 0),
        ("planner", 1),
        ("reviewer", 1),
    ]
    .into_iter()
    .enumerate()
    {
        let caller = caller(agent, person);
        let own = format!("{agent}@{}.agents.example", people()[person].0);
        let mail = mail_from(&own, &own);
        let result = rig.fetch(&caller, post(&mail)).await;
        assert_eq!(
            result.outcome,
            InvocationOutcome::Succeeded,
            "{:?}",
            result.detail
        );
        assert!(rig.would_pass(&caller, &mail));
        let claims = claims(&rig.sent_token(nth));
        assert_eq!(claims["sub"], format!("drn:agent:{agent}"));
        assert_eq!(claims["email"], own);
        addresses.insert(claims["email"].to_string());
    }
    assert_eq!(addresses.len(), 4);
}

#[tokio::test]
async fn a_forged_sender_or_an_unreadable_mail_is_refused_whatever_the_policy_says() {
    let rig = Rig::new().await;
    let boss = "boss@bob.agents.example";
    for agent in ["planner", "reviewer"] {
        let caller = caller(agent, 0);
        let own = format!("{agent}@alice.agents.example");
        let other_person = format!("{agent}@bob.agents.example");
        let mut draft_only = mail_from(&own, &own);
        draft_only["methodCalls"].as_array_mut().unwrap().pop();
        let mut copied = mail_from(&own, &own);
        copied["methodCalls"][0][1]["create"]["draft"]["cc"] = json!([{"email": boss}]);
        for (body, reason) in [
            (
                mail_from(boss, &own),
                format!("the mail's From can't be {boss}: put {own} there"),
            ),
            (
                mail_from(&other_person, &other_person),
                format!("the mail's From can't be {other_person}: put {own} there"),
            ),
            (
                mail_from(&own, boss),
                format!("the envelope's mailFrom can't be {boss}: put {own} there"),
            ),
            (draft_only, "(not-one-plain-mail)".to_owned()),
            (copied, "(not-one-plain-mail)".to_owned()),
        ] {
            assert!(!rig.would_pass(&caller, &body), "{agent}: {body}");
            let result = rig.fetch(&caller, post(&body)).await;
            assert_ne!(result.outcome, InvocationOutcome::Succeeded, "{body}");
            let told = result.detail.unwrap().to_string();
            assert!(told.contains(&reason), "{told}");
        }
    }
    assert!(rig.transport.requests().is_empty());
}

#[tokio::test]
async fn a_name_that_makes_no_address_is_refused_by_name_and_reaches_nobody() {
    let rig = Rig::new().await;
    let long = long_agent();
    for (agent, person, name) in [
        ("planner", 2, "carol.smith"),
        ("reviewer", 2, "carol.smith"),
        (long.as_str(), 0, long.as_str()),
    ] {
        let caller = caller(agent, person);
        let own = format!("{agent}@{}.agents.example", people()[person].0);
        assert!(!rig.would_pass(&caller, &mail_from(&own, &own)));
        let result = rig.fetch(&caller, session()).await;
        assert_ne!(result.outcome, InvocationOutcome::Succeeded);
        let told = result.detail.unwrap().to_string();
        assert!(
            told.contains(&format!("{name} has no mail address here")),
            "{told}"
        );
    }
    assert!(rig.transport.requests().is_empty());
}

#[tokio::test]
async fn a_caller_outside_a_real_chat_gets_no_mail_login() {
    let rig = Rig::new().await;
    let (_, subject) = people()[0].clone();
    let no_chat = Attestation::for_subject(
        AttestedSubject::one(subject).unwrap(),
        "planner".parse().unwrap(),
    )
    .bound_to("mail-call".parse().unwrap());
    let result = rig.fetch(&no_chat, session()).await;
    assert_eq!(result.error.as_deref(), Some("secret-authorization"));
    assert!(rig.transport.requests().is_empty());
}

#[tokio::test]
async fn the_two_logins_on_one_key_never_pass_for_each_other() {
    let directory = tempfile::tempdir().unwrap();
    let map = write_map(directory.path(), |_| {}).await;
    let loaded = load_with_bytes(&map, crate::current_uid()).await.unwrap();
    let resolver = loaded.scheduled.resolver.unwrap();
    let mail = issuer(&resolver, MAIL);
    let SignedLogin::Mail(domain) = &mail.login else {
        panic!("expected a mail login")
    };
    let sender = dekopon_broker_protocol::gateway_control::mail::MailSender::new(
        &"planner".parse().unwrap(),
        &"alice".parse().unwrap(),
        domain,
    )
    .unwrap();
    let audience = "https://mail.example.test:8443";
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let token = mail
        .confirmed()
        .await
        .unwrap()
        .sign_mail(audience, &sender, now..now + 60)
        .unwrap();
    assert_eq!(claims(token.expose())["exp"], now + 15);
    let verifier = Verifier::new(
        ISSUER.to_owned(),
        audience.to_owned(),
        PublishedKeys::new(
            Location::File(directory.path().join("signing-key.json")),
            reqwest::Client::new(),
        ),
    );
    for body in [RequestBody::Empty, RequestBody::Sha256] {
        assert!(
            verifier
                .verify_http(token.expose(), "agent.spawn", body)
                .await
                .is_err()
        );
    }

    let gateway = issuer(&resolver, GATEWAY).confirmed().await.unwrap();
    let scope = Scope {
        principal: "alice".parse().unwrap(),
        subject: "drn:slack:user:t0123abc:alice".parse().unwrap(),
        agent: "planner".parse().unwrap(),
        transport: "dev".parse().unwrap(),
        transport_kind: ChatTransportKind::Slack,
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: Some("t0123abc".to_owned()),
            id: "d0123abc".to_owned(),
            thread: None,
        },
        invocation: "spawn".parse().unwrap(),
        provider: None,
    };
    let token = gateway
        .sign_http(audience, "agent.spawn", &scope, 100..110, None)
        .unwrap();
    let (header, claims) = verified(token.expose());
    let kid = published().0;
    let jti = serde_json::from_str::<Value>(&claims).unwrap()["jti"].clone();
    assert_eq!(
        header,
        format!(r#"{{"alg":"RS256","typ":"dekopon-control+jwt","kid":"{kid}"}}"#)
    );
    assert_eq!(
        claims,
        format!(
            r#"{{"iss":"{ISSUER}","sub":"drn:principal:alice","act":{{"sub":"drn:agent:planner"}},"aud":"{audience}","iat":100,"exp":110,"jti":{jti},"operation":"agent.spawn","scope":{{"subject":"drn:slack:user:t0123abc:alice","transport":"dev","transportKind":"slack","conversation":{{"kind":"directMessage","container":"t0123abc","id":"d0123abc"}},"invocation":"spawn"}}}}"#
        )
    );
}

#[tokio::test]
async fn a_mail_binding_takes_only_the_servers_two_requests() {
    let directory = tempfile::tempdir().unwrap();
    for (field, value) in [
        ("allowedMethods", json!(["POST"])),
        ("allowedMethods", json!(["GET", "GET"])),
        ("allowedPaths", json!([{"match": "exact", "path": "/jmap"}])),
        (
            "allowedPaths",
            json!([
                {"match": "exact", "path": "/jmap/session"},
                {"match": "segmentPrefix", "path": "/jmap"},
            ]),
        ),
        ("allowQuery", json!(true)),
        ("maxInjections", json!(4)),
        ("sink", json!("httpBot")),
    ] {
        let map = write_map(directory.path(), |document| {
            document["secrets"][0]["bindings"][0][field] = value;
        })
        .await;
        let Err(SecretMapError::Validation { problems }) = load(&map, crate::current_uid()).await
        else {
            panic!("the binding must be refused")
        };
        assert_eq!(
            problems,
            [format!(
                "{MAIL} binding #1 is invalid: a mail login takes sink httpBearer, allowedMethods GET and POST, allowedPaths exact /jmap/session and exact /jmap, no allowQuery, and a maxInjections of at most 3"
            )]
        );
    }
    let map = write_map(directory.path(), |document| {
        document["secrets"][0]["bindings"][0]["operation"] = json!("mail.send");
    })
    .await;
    let Err(SecretMapError::Validation { problems }) = load(&map, crate::current_uid()).await
    else {
        panic!("a gateway operation must be refused")
    };
    assert_eq!(
        problems,
        [format!(
            "{MAIL} binding #1 operation requires a control signedJwt"
        )]
    );
}

#[tokio::test]
async fn a_bad_mail_domain_is_reported_beside_the_other_problems() {
    let directory = tempfile::tempdir().unwrap();
    let map = write_map(directory.path(), |document| {
        let source = &mut document["secrets"][0]["source"];
        source["mailDomain"] = json!("agents_mail.example");
        source["iss"] = json!("not a URL");
    })
    .await;
    let Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) =
        load(&map, crate::current_uid()).await
    else {
        panic!("the domain must be refused")
    };
    assert!(matches!(
        jwt_problems
            .iter()
            .map(|problem| &problem.source)
            .collect::<Vec<_>>()
            .as_slice(),
        [
            SignedJwtConfigError::Issuer,
            SignedJwtConfigError::MailDomain(_)
        ]
    ));
}
