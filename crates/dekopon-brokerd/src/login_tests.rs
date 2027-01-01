use std::{fs, io::Read as _, net::SocketAddr, os::unix::fs::PermissionsExt as _, path::PathBuf};

use dekopon_broker::{
    AssetInvocationResult, Attestation, CredentialAccess, CredentialWarning, LoginGap,
};
use dekopon_broker_host::{Streams, asset::AssetInputs};
use dekopon_broker_protocol::gateway_control::{RequestBody, Verifier};
use dekopon_capability::InvocationOutcome::{self, Denied, Failed, Succeeded};
use dekopon_core::SecretUseProposal;
use dekopon_test_support::{CaptureLayer, provider_fixture};
use serde_json::{Value, json};
use tracing_subscriber::prelude::*;

use crate::{
    BrokerdError, Candidate, Coordination, Mode, RECONCILIATION_OWNER, StartupWarning,
    test_tls::{ApiFailure, TestTls, TokenApi, response},
    tests::{
        Reload, candidate_or_refusal, generation_invocation, reloaded, write_config,
        write_owner_only,
    },
};

const LOGIN_A: &str = "drn:secret:example/service-a";
const LOGIN_B: &str = "drn:secret:example/service-b";
const NO_LOGIN: &str = "drn:secret:example/no-login";
const MISSPELLED: &str = "drn:secret:example/servce-b";
const PUSHED: &str = "drn:secret:example/pushed";
const TOKEN_A: &str = "made-up-service-a-token";
const TOKEN_B: &str = "made-up-service-b-token";
const TOKEN_PUSHED: &str = "made-up-pushed-token";
const FETCH: &str = "http-probe.fetch";
const PURGE: &str = "http-probe.purge";
const UPPER: &str = "cli-probe.upper";
const COUNT: &str = "cli-probe.count";
const UNBOUND: &str = "this command's login isn't set up here";
const POLICIES: &str = r#"
@id("prompt")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"reader");

@id("commands")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"http-probe.fetch", Dekopon::Action::"http-probe.purge",
                  Dekopon::Action::"cli-probe.upper", Dekopon::Action::"cli-probe.count"],
       resource)
when { context.agent == "reader" };
"#;

struct Service {
    authority: String,
    api: TokenApi,
}

impl Service {
    fn answering(tls: &TestTls, responses: Vec<Vec<u8>>) -> Self {
        let api = TokenApi::serving(tls, responses);
        let address: SocketAddr = api
            .endpoint
            .trim_start_matches("https://")
            .parse()
            .expect("API address");
        Self {
            authority: format!("localhost:{}", address.port()),
            api,
        }
    }

    fn ok(tls: &TestTls, calls: usize) -> Self {
        Self::answering(tls, vec![response("200 OK", "{}"); calls])
    }

    async fn assert_fetch(&mut self, broker: &Coordination, login: &str) {
        let client = visit(broker, FETCH, &self.authority).await;
        assert_eq!(
            (client, self.api.finish()),
            ((Succeeded, None), Ok(())),
            "{login} at {} (client, HTTPS fixture)",
            self.authority
        );
    }

    fn authorizations(&self) -> Vec<Option<String>> {
        self.heard()
            .into_iter()
            .map(|heard| heard.authorization)
            .collect()
    }

    fn heard(&self) -> Vec<Heard> {
        self.api.requests.try_iter().map(Heard::new).collect()
    }
}

struct Heard {
    authorization: Option<String>,
    push: Option<String>,
}

impl Heard {
    fn new(request: Vec<u8>) -> Self {
        let request = String::from_utf8(request).expect("a text request");
        assert!(request.contains(" /items HTTP/1.1\r\n"), "the asked target");
        Self::parse(&request)
    }

    fn parse(request: &str) -> Self {
        let header = |wanted: &str| {
            let mut values = request
                .lines()
                .filter_map(|line| line.split_once(": "))
                .filter(|(name, _)| name.eq_ignore_ascii_case(wanted))
                .map(|(_, value)| value.to_owned());
            let value = values.next();
            assert_eq!(values.next(), None, "one {wanted} header at most");
            value
        };
        let heard = Self {
            authorization: header("authorization"),
            push: header("x-dekopon-egress-push"),
        };
        for token in [TOKEN_A, TOKEN_B] {
            let sent = usize::from(heard.authorization == bearer(token));
            assert_eq!(
                request.matches(token).count(),
                sent,
                "{token} anywhere else"
            );
        }
        heard
    }
}

fn bearer(token: &str) -> Option<String> {
    Some(format!("Bearer {token}"))
}

struct Deployment {
    gateway: Option<PathBuf>,
    root: tempfile::TempDir,
    document: Value,
    secrets: Vec<Value>,
    policies: String,
}

impl Deployment {
    fn new(tls: &TestTls, hosts: &[&str]) -> Self {
        let root = tempfile::tempdir().expect("deployment root");
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).expect("private root");
        for provider in ["http-probe", "cli-probe"] {
            write_owner_only(
                &root.path().join(format!("{provider}.wasm")),
                &fs::read(provider_fixture(&format!("{provider}-provider.wasm")))
                    .expect("provider fixture"),
            );
        }
        write_owner_only(&root.path().join("service-a"), TOKEN_A.as_bytes());
        write_owner_only(&root.path().join("service-b"), TOKEN_B.as_bytes());
        write_owner_only(&root.path().join("pushed"), TOKEN_PUSHED.as_bytes());
        write_owner_only(&root.path().join("ca.pem"), tls.ca_pem.as_bytes());
        let http = json!({
            "allowedHosts": hosts, "allowedMethods": ["GET", "DELETE"], "maxRequests": 1,
            "maxRequestBytes": 4096, "maxResponseBytes": 4096
        });
        let document = json!({
            "apiVersion": crate::config::CONFIG_API_VERSION,
            "socketPath": "broker.sock",
            "policiesPath": "policies.cedar",
            "secretMapPath": "secret-map.yaml",
            "providers": ["http-probe.wasm", "cli-probe.wasm"],
            "http": {"extraCABundles": [root.path().join("ca.pem")], "nonPublicHttps": hosts},
            "identities": [{
                "uid": crate::current_uid(),
                "principal": RECONCILIATION_OWNER,
                "actor": {"type": "service", "principal": RECONCILIATION_OWNER},
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
            }],
            "principals": {"alice": {"subjects": ["drn:slack:user:t0123abc:u0123abc"]}},
            "agents": {"reader": {"credentials": {}}},
            "capabilities": {
                "http-probe": {
                    "constraints": {"timeoutMs": 10_000, "http": http},
                    "capabilities": {FETCH: {}, PURGE: {}}
                },
                "cli-probe": {"capabilities": {
                    UPPER: {"constraints": {"timeoutMs": 5_000}},
                    COUNT: {"constraints": {"timeoutMs": 5_000, "http": http}}
                }}
            }
        });
        Self {
            gateway: None,
            root,
            document,
            secrets: Vec::new(),
            policies: POLICIES.to_owned(),
        }
    }

    fn two_logins(tls: &TestTls, hosts: &[&str]) -> Self {
        let mut deployment = Self::new(tls, hosts);
        deployment.login(LOGIN_A, "service-a", &[FETCH, PURGE], hosts[0]);
        deployment.login(LOGIN_B, "service-b", &[FETCH, PURGE], hosts[1]);
        deployment.list("http-probe", json!({"default": [LOGIN_A, LOGIN_B]}));
        deployment
    }

    fn two_requests(&mut self, method: &str, first: &str, get: &str) {
        write_owner_only(
            &self.root.path().join("http-probe.wasm"),
            &two_request_component(method, first, get),
        );
        let probe = &mut self.document["capabilities"]["http-probe"];
        probe["capabilities"] = json!({FETCH: {}});
        probe["constraints"]["http"]["maxRequests"] = json!(2);
        self.policies = self
            .policies
            .replace(r#", Dekopon::Action::"http-probe.purge""#, "");
    }

    fn sign_first_login(&mut self, origin: &str) -> Verifier {
        use crate::secrets::signed_jwt_tests::{KEY, published};
        use dekopon_broker_protocol::gateway_control::jwks::{Location, PublishedKeys};

        let root = self.root.path();
        let jwks = root.join("jwks.json");
        write_owner_only(&jwks, published().1.to_string().as_bytes());
        write_owner_only(&root.join("key.pem"), KEY);
        let issuer = "https://issuer.example";
        self.secrets[0]["source"] = json!({
            "kind":"signedJwt", "privateKey":root.join("key.pem"), "iss":issuer, "jwksUri":jwks
        });
        self.secrets[0]["bindings"][0]["operation"] = json!("api.access");
        Verifier::new(
            issuer.into(),
            origin.to_owned(),
            PublishedKeys::new(Location::File(jwks), reqwest::Client::new()),
        )
    }

    fn config(&self) -> PathBuf {
        self.root.path().join("broker.yaml")
    }

    fn login(&mut self, secret: &str, file: &str, commands: &[&str], host: &str) {
        self.secrets.push(json!({
            "drn": secret,
            "source": {"kind": "secureFile", "path": self.root.path().join(file)},
            "destinations": [host],
            "bindings": [binding(file, "httpBearer", commands, &[host])]
        }));
    }

    fn needs_none(&mut self, commands: &[&str], hosts: &[&str]) {
        self.secrets.push(json!({
            "drn": NO_LOGIN,
            "destinations": hosts,
            "bindings": [binding("no-login", "none", commands, hosts)]
        }));
    }

    fn enable_egress(&mut self) {
        self.secrets.push(json!({
            "drn": PUSHED,
            "source": {"kind": "secureFile", "path": self.root.path().join("pushed")},
            "destinations": ["model.example"],
            "bindings": [{
                "id": "pushed", "capabilities": [FETCH], "sink": "vmEgressProfile",
                "allowedHosts": ["model.example"], "allowedMethods": ["POST"],
                "allowedPaths": [{"match": "exact", "path": "/v1/messages"}]
            }]
        }));
        self.document["agents"]["reader"]["credentials"]["http-probe"]["egress"] = json!([PUSHED]);
        self.document["capabilities"]["http-probe"]["capabilities"][FETCH] =
            json!({"egressProfile": {"drn": PUSHED}});
        self.policies.push_str(&format!(
            r#"@id("push") permit(principal == Dekopon::Principal::"alice",
                action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{PUSHED}")
                when {{ context.selection == "egress" }};"#
        ));
    }

    fn list(&mut self, provider: &str, logins: Value) {
        self.document["agents"]["reader"]["credentials"][provider] = logins;
    }

    fn write(&self) {
        write_owner_only(
            &self.root.path().join("secret-map.yaml"),
            &serde_json::to_vec(&json!({
                "apiVersion": crate::SECRET_MAP_API_VERSION,
                "mapRevision": "fixture",
                "secrets": self.secrets
            }))
            .expect("secret map serializes"),
        );
        write_owner_only(
            &self.root.path().join("policies.cedar"),
            self.policies.as_bytes(),
        );
        write_config(&self.config(), &self.document);
    }

    async fn serving(&self) -> Coordination {
        self.write();
        let paths = crate::ConfigPaths {
            broker: self.config(),
            gateway: self.gateway.clone(),
        };
        let (candidate, report) = candidate_or_refusal(paths, Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        Coordination::new(self.config(), candidate.expect("the broker boots"))
    }

    async fn reload(&self, broker: &Coordination) {
        self.write();
        let (_, outcome) = reloaded(broker).await;
        assert!(matches!(outcome, Reload::Applied), "{outcome:?}");
    }

    async fn checked(&self) -> Checked {
        self.write();
        let report =
            crate::check_with_gateway(self.config(), None, None, self.gateway.as_deref()).await;
        Checked {
            problems: report
                .problems
                .into_iter()
                .map(|problem| {
                    let BrokerdError::CredentialAccess(warning) = problem else {
                        panic!("only credential problems: {problem:?}");
                    };
                    warning
                })
                .collect(),
            refused: report
                .warnings
                .into_iter()
                .filter_map(|warning| {
                    if let StartupWarning::RefusedCommand(warning) = warning {
                        return Some(warning);
                    }
                    assert!(
                        matches!(warning, StartupWarning::ScopeKinds { .. }),
                        "only refused commands: {warning:?}"
                    );
                    None
                })
                .collect(),
        }
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
struct Checked {
    problems: Vec<CredentialWarning>,
    refused: Vec<CredentialWarning>,
}

fn binding(id: &str, sink: &str, commands: &[&str], hosts: &[&str]) -> Value {
    json!({
        "id": id, "capabilities": commands, "sink": sink, "allowedHosts": hosts,
        "allowedMethods": ["GET", "DELETE"],
        "allowedPaths": [{"match": "segmentPrefix", "path": "/"}]
    })
}

fn chat_claim() -> Attestation {
    tool_lists::claim(
        "drn:slack:user:t0123abc:u0123abc",
        "first",
        dekopon_broker::ConversationKind::DirectMessage,
    )
}

async fn run(
    candidate: &Candidate,
    capability: &str,
    input: Value,
    secret: Option<&str>,
) -> (AssetInvocationResult, String) {
    run_as(candidate, capability, input, secret, chat_claim()).await
}

async fn run_as(
    candidate: &Candidate,
    capability: &str,
    input: Value,
    secret: Option<&str>,
    claim: Attestation,
) -> (AssetInvocationResult, String) {
    let proposal = secret.map(|secret| SecretUseProposal::HttpBearer {
        secret: secret.parse().expect("DRN"),
    });
    run_proposal(candidate, capability, input, proposal, claim).await
}

async fn run_proposal(
    candidate: &Candidate,
    capability: &str,
    input: Value,
    proposal: Option<SecretUseProposal>,
    claim: Attestation,
) -> (AssetInvocationResult, String) {
    let peer = &candidate.ready.identities[&crate::current_uid()];
    let mut request = generation_invocation("login-call", false);
    request.capability = capability.parse().expect("capability");
    request.input = input;
    request.secret_use = proposal;
    let claim = claim.bound_to(request.id.clone());
    let (stdout, mut reader) = std::os::unix::net::UnixStream::pair().expect("stdout pair");
    let assets = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout: stdout.into(),
        }),
        ..Default::default()
    };
    let result = candidate
        .ready
        .broker
        .invoke(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&claim),
            request,
            assets,
        )
        .await
        .expect("the broker answers");
    let mut printed = String::new();
    reader
        .read_to_string(&mut printed)
        .expect("the command's stdout");
    (result, printed)
}

async fn visit(
    broker: &Coordination,
    capability: &str,
    host: &str,
) -> (InvocationOutcome, Option<String>) {
    let (result, _) = run(
        &broker.active(),
        capability,
        json!({"uri": format!("https://{host}/items")}),
        None,
    )
    .await;
    (
        result.result.outcome,
        result.result.detail.map(|detail| detail.message),
    )
}

fn refused(message: &str) -> (InvocationOutcome, Option<String>) {
    (Denied, Some(message.to_owned()))
}

fn two_request_component(method: &str, first: &str, get: &str) -> Vec<u8> {
    let manifest = json!({
        "apiVersion":"dekopon.dev/provider/v1alpha1", "id":"http-probe",
        "description":"Download fixture", "commandWords":["httpprobe"],
        "capabilities":[{"id":FETCH,"description":"Create and download a file",
            "inputSchema":{"type":"object"}}]
    })
    .to_string();
    wat::parse_str(format!(r#"(component
        (import "dekopon:http/client@1.1.0" (instance $http
            (type $h (record (field "name" string) (field "value" (list u8))))
            (export "header" (type $header (eq $h)))
            (type $req (record (field "method" string) (field "uri" string) (field "headers" (list $header)) (field "body" (list u8))))
            (export "request" (type $request (eq $req)))
            (type $res (record (field "status" u16) (field "headers" (list $header)) (field "body" (list u8))))
            (export "response" (type $response (eq $res)))
            (type $codes (enum "invalid-method" "invalid-uri" "invalid-header" "request-too-large" "denied" "host-call-limit" "dns" "connect" "tls" "timeout" "protocol" "response-too-large" "internal"))
            (export "error-code" (type $code (eq $codes)))
            (type $err (record (field "code" $code) (field "message" string)))
            (export "http-error" (type $error (eq $err)))
            (export "send" (func (param "request" $request) (result (result $response (error $error)))))
        ))
        (core module $mem (memory (export "memory") 2)
            (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 65536))
        (core instance $mem (instantiate $mem))
        (alias core export $mem "memory" (core memory $memory))
        (alias core export $mem "realloc" (core func $realloc))
        (core func $send (canon lower (func $http "send") (memory $memory) (realloc $realloc)))
        (core module $reader
            (import "mem" "memory" (memory 2))
            (import "host" "send" (func $send (param i32 i32 i32 i32 i32 i32 i32 i32 i32)))
            (data (i32.const 128) "{method}")
            (data (i32.const 160) "GET")
            (data (i32.const 256) "{first}")
            (data (i32.const 512) "{get}")
            (data (i32.const 1024) "{manifest}")
            (func (export "describe") (result i32)
                i32.const 0 i32.const 1024 i32.store
                i32.const 4 i32.const {manifest_len} i32.store i32.const 0)
            (func (export "run-command") (param i32 i32 i32) (result i32) unreachable)
            (func (export "invoke") (param i32 i32 i32 i32) (result i32)
                i32.const 128 i32.const {method_len} i32.const 256 i32.const {first_len}
                i32.const 0 i32.const 0 i32.const 0 i32.const 0 i32.const 32 call $send
                i32.const 32 i32.load8_u if unreachable end
                i32.const 160 i32.const 3 i32.const 512 i32.const {get_len}
                i32.const 0 i32.const 0 i32.const 0 i32.const 0 i32.const 32 call $send
                i32.const 32 i32.load8_u if unreachable end
                i32.const 16))
        (core instance $reader (instantiate $reader (with "mem" (instance $mem))
            (with "host" (instance (export "send" (func $send))))))
        (func (export "describe") (result string) (canon lift (core func $reader "describe") (memory $memory)))
        (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
            (canon lift (core func $reader "run-command") (memory $memory) (realloc $realloc)))
        (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
            (canon lift (core func $reader "invoke") (memory $memory) (realloc $realloc)))
    )"#,
        manifest_len = manifest.len(), manifest = manifest.replace('"', "\\\""),
        method_len = method.len(), first_len = first.len(), get_len = get.len(),
    )).expect("two-request component")
}

#[tokio::test(flavor = "multi_thread")]
async fn one_invocation_posts_with_the_exact_login_then_downloads_without_it() {
    let names = vec!["api.example.com".to_owned(), "a.b.example.com".to_owned()];
    let tls = TestTls::for_names(names.clone());
    let service = Service::ok(&tls, 2);
    let mut pin = dekopon_http_host::LoopbackHttpsPin::new(
        &service.authority,
        service
            .api
            .endpoint
            .trim_start_matches("https://")
            .parse()
            .unwrap(),
        tls.ca_pem.clone().into_bytes(),
    )
    .unwrap();
    pin.dns_names = names;
    let mut deployment = Deployment::new(&tls, &["*.example.com", "api.example.com"]);
    deployment.two_requests(
        "POST",
        "https://api.example.com/items",
        "https://a.b.example.com/items",
    );
    deployment.document["http"]["nonPublicHttps"] =
        json!(["api.example.com:443", "a.b.example.com:443"]);
    deployment.document["capabilities"]["http-probe"]["constraints"]["http"]["allowedMethods"] =
        json!(["POST", "GET"]);
    deployment.login(LOGIN_A, "service-a", &[FETCH], "api.example.com");
    deployment.secrets[0]["bindings"][0]["allowedMethods"] = json!(["POST"]);
    deployment.list("http-probe", json!({"default":[LOGIN_A]}));
    let checked = deployment.checked().await;
    assert_eq!(checked.problems, []);
    assert_eq!(
        checked.refused,
        [CredentialWarning::Refused {
            agent: "reader".parse().unwrap(),
            provider: "http-probe".parse().unwrap(),
            capabilities: vec![FETCH.parse().unwrap()],
            gap: LoginGap::Hosts(vec!["*.example.com".into()]),
        }]
    );

    deployment.needs_none(&[FETCH], &["*.example.com"]);
    deployment.secrets[1]["bindings"][0]["allowedMethods"] = json!(["GET"]);
    deployment.list("http-probe", json!({"default":[NO_LOGIN, LOGIN_A]}));
    assert_eq!(deployment.checked().await, Checked::default());

    let broker = crate::CONTROL_RELOAD_HTTPS_PIN
        .scope(pin, deployment.serving())
        .await;
    let (result, _) = run(&broker.active(), FETCH, json!({}), None).await;
    assert_eq!(result.result.outcome, Succeeded, "{result:?}");
    let mut heard = service.api.requests.try_iter();
    for (method, host, login) in [
        ("POST", "api.example.com", bearer(TOKEN_A)),
        ("GET", "a.b.example.com", None),
    ] {
        let request = heard.next().expect("one request per host");
        let text = std::str::from_utf8(&request).unwrap();
        assert!(text.starts_with(&format!("{method} /items HTTP/1.1\r\n")));
        assert!(text.contains(&format!("\r\nhost: {host}\r\n")));
        assert_eq!(Heard::new(request).authorization, login);
    }
    assert!(heard.next().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_login_follows_the_binding_for_named_and_host_selected_requests() {
    use dekopon_broker_protocol::{AskedRequest, SendQuestion};
    use sha2::{Digest as _, Sha256};

    let tls = TestTls::new();
    let (a, b) = (Service::ok(&tls, 6), Service::ok(&tls, 1));
    let mut deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    let root = deployment.root.path();
    deployment.document["http"] = json!({
        "nonPublicHttps":[a.authority, b.authority],
        "hostCABundles":{(a.authority.clone()):root.join("ca.pem")}
    });
    let origin = format!("https://{}", a.authority);
    let verifier = deployment.sign_first_login(&origin);
    let binding = &mut deployment.secrets[0]["bindings"][0];
    binding["allowedMethods"] = json!(["GET", "PATCH", "DELETE", "PUT"]);
    binding["allowedPaths"] =
        json!([{"match":"segmentPrefix","path":"/api"},{"match":"exact","path":"/version"}]);
    let http = &mut deployment.document["capabilities"]["http-probe"]["constraints"]["http"];
    http["allowedMethods"] = json!(["GET", "PATCH", "DELETE", "PUT", "OPTIONS"]);
    let query = "/api/v1/pods?labelSelector=app%3Dweb";
    let get = json!({"uri":format!("{origin}{query}")});
    let broker = deployment.serving().await;
    let (closed, _) = run(&broker.active(), FETCH, get, None).await;
    assert_eq!(closed.result.outcome, Denied);
    deployment.secrets[0]["bindings"][0]["allowQuery"] = json!(true);
    assert!(deployment.checked().await.problems.is_empty());
    deployment.reload(&broker).await;
    let active = broker.active();
    let peer = &active.ready.identities[&crate::current_uid()];
    let requests = [query, "/apix", "/version", "/version/more"].map(|path| AskedRequest {
        method: "GET".into(),
        url: format!("{origin}{path}"),
        headers: Default::default(),
        body: String::new(),
    });
    let passes = active
        .ready
        .broker
        .would_pass(
            &peer.context,
            peer.attestor.as_ref(),
            &chat_claim(),
            &"ask".parse().unwrap(),
            SendQuestion {
                provider: "http-probe".parse().unwrap(),
                capability: FETCH.parse().unwrap(),
                requests: requests.into(),
            },
        )
        .unwrap();
    assert_eq!(passes, [true, false, true, false]);
    for (method, uri, login) in [
        ("GET", format!("{origin}/apix"), None),
        ("OPTIONS", format!("{origin}/api"), Some(LOGIN_A)),
        ("GET", format!("https://{}/api", b.authority), Some(LOGIN_A)),
    ] {
        let (result, _) = run(&active, FETCH, json!({"method":method,"uri":uri}), login).await;
        assert_eq!(result.result.outcome, Denied, "{method}");
    }
    assert!(a.api.requests.try_recv().is_err() && b.api.requests.try_recv().is_err());
    for (method, path, body, login) in [
        ("GET", query, "", None),
        (
            "PATCH",
            "/api/v1/pods/web",
            r#"{"enabled":true}"#,
            Some(LOGIN_A),
        ),
        ("DELETE", "/api/v1/pods/web", "", None),
        ("PUT", "/api", "{}", None),
        ("GET", "/version", "", Some(LOGIN_A)),
    ] {
        let mut input = json!({"method":method,"uri":format!("{origin}{path}")});
        let expected = if body.is_empty() {
            RequestBody::Empty
        } else {
            input["headers"] = json!([{"name":"content-type","value":"application/json"}]);
            input["body"] = json!(body);
            RequestBody::Sha256
        };
        let (result, _) = run(&active, FETCH, input, login).await;
        assert_eq!(
            result.result.outcome, Succeeded,
            "{method} {:?}",
            result.result.error
        );
        let request = String::from_utf8(a.api.requests.try_recv().unwrap()).unwrap();
        assert!(request.starts_with(&format!("{method} {path} HTTP/1.1\r\n")));
        assert_eq!(request.split_once("\r\n\r\n").unwrap().1, body);
        let authorization = Heard::parse(&request).authorization.unwrap();
        let token = authorization.strip_prefix("Bearer ").unwrap();
        let proof = verifier
            .verify_http(token, "api.access", expected)
            .await
            .unwrap();
        assert_eq!(
            proof.body_sha256,
            (!body.is_empty()).then(|| Sha256::digest(body).into())
        );
    }
    assert!(a.api.requests.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_merge_patch_passes_a_route_fence_but_its_body_is_opaque_to_policy() {
    use sha2::{Digest as _, Sha256};

    let tls = TestTls::new();
    let service = Service::ok(&tls, 2);
    let origin = format!("https://{}", service.authority);
    let mut deployment = Deployment::new(&tls, &[&service.authority]);
    deployment.login(LOGIN_A, "service-a", &[FETCH], &service.authority);
    deployment.list("http-probe", json!({"default":[LOGIN_A]}));
    let verifier = deployment.sign_first_login(&origin);
    deployment.secrets[0]["bindings"][0]["allowedMethods"] = json!(["PATCH"]);
    deployment.document["capabilities"]["http-probe"]["constraints"]["http"]["allowedMethods"] =
        json!(["GET", "DELETE", "PATCH"]);
    deployment.policies.push_str(r#"
        @id("route") forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
        when { context has request }
        unless { context.request.method == "PATCH" && context.request.url.path == "/api/v1/pods/web" };
    "#);
    let broker = deployment.serving().await;
    let body = r#"{"enabled":true}"#;
    let patch = json!({
        "method":"PATCH", "uri":format!("{origin}/api/v1/pods/web"),
        "headers":[{"name":"content-type","value":"application/merge-patch+json"}],
        "body":body
    });
    let (sent, _) = run(&broker.active(), FETCH, patch.clone(), None).await;
    assert_eq!(sent.result.outcome, Succeeded);
    let request = String::from_utf8(service.api.requests.try_recv().unwrap()).unwrap();
    assert!(request.starts_with("PATCH /api/v1/pods/web HTTP/1.1\r\n"));
    assert_eq!(request.split_once("\r\n\r\n").unwrap().1, body);
    let authorization = Heard::parse(&request).authorization.unwrap();
    let proof = verifier
        .verify_http(
            authorization.strip_prefix("Bearer ").unwrap(),
            "api.access",
            RequestBody::Sha256,
        )
        .await
        .unwrap();
    assert_eq!(proof.body_sha256, Some(Sha256::digest(body).into()));

    deployment.policies.push_str(
        r#"
        @id("enabled") forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
        when { context has request }
        unless { context.request.body.enabled };
    "#,
    );
    deployment.reload(&broker).await;
    let captured = CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let (refused, _) = run(&broker.active(), FETCH, patch, None).await;
    assert_eq!(refused.result.outcome, Denied);
    assert!(service.api.requests.try_recv().is_err());
    let decisions = captured.events_where(
        "dekopon_broker::audit",
        &[("decision.point", "http.request")],
    );
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].field("policy.error_ids"), Some("enabled"));
    let opaque = captured.events_where(
        "dekopon_broker::audit",
        &[("audit.event", "policy.request.body_opaque")],
    );
    assert_eq!(opaque.len(), 1);
    assert_eq!(opaque[0].field("request.body.reason"), Some("media-type"));
}

#[tokio::test(flavor = "multi_thread")]
async fn repeated_signed_gets_in_one_invocation_use_fresh_tokens_up_to_the_limit() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 8);
    let origin = format!("https://{}", service.authority);
    let target = "/api/v1/pods?labelSelector=app%3Dweb";
    let uri = format!("{origin}{target}");
    let mut deployment = Deployment::new(&tls, &[&service.authority, "other.example:443"]);
    deployment.two_requests("GET", &uri, &uri);
    deployment.login(LOGIN_A, "service-a", &[FETCH], &service.authority);
    deployment.needs_none(&[FETCH], &["other.example:443"]);
    deployment.list("http-probe", json!({"default":[NO_LOGIN, LOGIN_A]}));
    let verifier = deployment.sign_first_login(&origin);
    let binding = &mut deployment.secrets[0]["bindings"][0];
    binding["allowedMethods"] = json!(["GET"]);
    binding["allowedPaths"] = json!([{"match":"segmentPrefix","path":"/api"}]);
    binding["allowQuery"] = json!(true);

    let mut tokens = std::collections::BTreeSet::new();
    for (limit, expected) in [(1, Failed), (2, Succeeded)] {
        deployment.secrets[0]["bindings"][0]["maxInjections"] = json!(limit);
        let broker = deployment.serving().await;
        for login in [None, Some(LOGIN_A)] {
            let (result, _) = run(&broker.active(), FETCH, json!({}), login).await;
            assert_eq!(result.result.outcome, expected);
            for _ in 0..limit {
                let request = String::from_utf8(service.api.requests.try_recv().unwrap()).unwrap();
                assert!(request.starts_with(&format!("GET {target} HTTP/1.1\r\n")));
                let authorization = Heard::parse(&request).authorization.unwrap();
                let token = authorization.strip_prefix("Bearer ").unwrap();
                verifier
                    .verify_http(token, "api.access", RequestBody::Empty)
                    .await
                    .unwrap();
                assert!(tokens.insert(authorization));
            }
            assert!(service.api.requests.try_recv().is_err());
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_ca_trusts_only_its_host_and_port_alongside_global_roots() {
    let tls = TestTls::new();
    let global = TestTls::new();
    let (a, b, c) = (
        Service::ok(&tls, 1),
        Service::ok(&tls, 1),
        Service::ok(&global, 1),
    );
    let hosts = [&a, &b, &c].map(|service| service.authority.as_str());
    let mut deployment = Deployment::new(&global, &hosts);
    deployment.needs_none(&[FETCH, PURGE], &hosts);
    deployment.list("http-probe", json!([NO_LOGIN]));
    let ca = deployment.root.path().join("host.pem");
    write_owner_only(&ca, tls.ca_pem.as_bytes());
    deployment.document["http"]["hostCABundles"] = json!({
        (a.authority.to_uppercase()): ca,
        (b.authority.replace("localhost", "other.example")): ca,
        (c.authority.clone()): ca
    });
    assert!(deployment.checked().await.problems.is_empty());
    let broker = deployment.serving().await;
    for service in [&a, &c] {
        assert_eq!(
            visit(&broker, FETCH, &service.authority).await,
            (Succeeded, None)
        );
        assert_eq!(service.authorizations(), [None]);
    }
    let (_, printed) = run(
        &broker.active(),
        FETCH,
        json!({"uri":format!("https://{}/items",b.authority),"catchError":true}),
        None,
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(&printed).unwrap(),
        json!({"caughtError":"Tls"})
    );
    assert!(b.api.requests.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn one_command_sends_each_host_its_own_login_and_never_the_others() {
    let tls = TestTls::new();
    let (a, b) = (Service::ok(&tls, 1), Service::ok(&tls, 1));
    let deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    let broker = deployment.serving().await;

    for service in [&a, &b] {
        assert_eq!(
            visit(&broker, FETCH, &service.authority).await,
            (Succeeded, None)
        );
    }

    assert_eq!(a.authorizations(), [bearer(TOKEN_A)]);
    assert_eq!(b.authorizations(), [bearer(TOKEN_B)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_cannot_send_its_own_value_in_the_header_its_hosts_login_owns() {
    let tls = TestTls::new();
    let (a, b) = (Service::ok(&tls, 1), Service::ok(&tls, 1));
    let mut deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    let login = &mut deployment.secrets[0]["bindings"][0];
    login["sink"] = json!("httpHeader");
    login["header"] = json!("X-Subscription-Token");
    let broker = deployment.serving().await;

    let forged = json!({
        "uri": format!("https://{}/items", a.authority),
        "headers": [{"name": "X-SUBSCRIPTION-TOKEN", "value": "forged"}]
    });
    let (refused, _) = run(&broker.active(), FETCH, forged, None).await;

    assert_eq!(refused.result.outcome, Failed);
    assert!(a.api.requests.try_recv().is_err(), "nothing is sent");
    assert_eq!(visit(&broker, FETCH, &a.authority).await, (Succeeded, None));
    let request =
        String::from_utf8(a.api.requests.try_recv().expect("one request")).expect("a text request");
    assert!(
        request.contains(&format!("\r\nx-subscription-token: {TOKEN_A}\r\n")),
        "{request}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_redirect_from_one_logins_host_to_the_others_is_never_followed() {
    let tls = TestTls::new();
    let b = Service::ok(&tls, 1);
    let a = Service::answering(
        &tls,
        vec![
            format!(
                "HTTP/1.1 302 Found\r\nLocation: https://{}/items\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                b.authority
            )
            .into_bytes(),
        ],
    );
    let deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    let broker = deployment.serving().await;

    let (result, printed) = run(
        &broker.active(),
        FETCH,
        json!({"uri": format!("https://{}/items", a.authority)}),
        None,
    )
    .await;

    assert_eq!(result.result.outcome, Succeeded);
    assert_eq!(
        serde_json::from_str::<Value>(&printed).expect("the probe prints JSON")["status"],
        302
    );
    assert_eq!(a.authorizations(), [bearer(TOKEN_A)]);
    assert_eq!(b.authorizations(), [], "the second server hears nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_no_login_covers_is_refused_until_it_is_marked_as_needing_none() {
    let tls = TestTls::new();
    let [a, b, c] = [1, 1, 1].map(|calls| Service::ok(&tls, calls));
    let hosts = [&a, &b, &c].map(|service| service.authority.as_str());
    let mut deployment = Deployment::two_logins(&tls, &hosts);
    let broker = deployment.serving().await;
    let captured = CaptureLayer::new();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));

    assert_eq!(
        visit(&broker, FETCH, hosts[2]).await,
        refused(&format!("{UNBOUND} for {}", hosts[2]))
    );

    assert_eq!(c.authorizations(), [], "nothing is sent");
    drop(guard);
    assert_recorded(
        &captured,
        "broker.login",
        FETCH,
        &format!("{LOGIN_A},{LOGIN_B}"),
    );

    deployment.needs_none(&[FETCH], &hosts[2..]);
    deployment.list(
        "http-probe",
        json!({"default": [LOGIN_A, LOGIN_B, NO_LOGIN]}),
    );
    deployment.reload(&broker).await;

    assert_eq!(visit(&broker, FETCH, hosts[2]).await, (Succeeded, None));
    assert_eq!(c.authorizations(), [None]);
    assert_eq!(visit(&broker, FETCH, hosts[0]).await, (Succeeded, None));
    assert_eq!(a.authorizations(), [bearer(TOKEN_A)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_misspelled_default_is_named_when_its_host_is_refused_beside_one_or_two_others() {
    let tls = TestTls::new();
    for bound in [&[LOGIN_A][..], &[LOGIN_A, LOGIN_B]] {
        let [a, b, c] = [0, 0, 1].map(|calls| Service::ok(&tls, calls));
        let hosts = [&a, &b, &c].map(|service| service.authority.as_str());
        let mut deployment = Deployment::two_logins(&tls, &hosts);
        let listed = [&[MISSPELLED], bound].concat();
        deployment.list("http-probe", json!({"default": listed}));
        let broker = deployment.serving().await;
        let captured = CaptureLayer::new();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));

        assert_eq!(
            visit(&broker, FETCH, hosts[2]).await,
            refused(&format!("{UNBOUND} for {}", hosts[2]))
        );

        drop(guard);
        assert_recorded(&captured, "broker.login", FETCH, &listed.join(","));
        assert_eq!(c.authorizations(), []);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_egress_push_rides_whichever_login_the_host_picks_and_never_an_empty_one() {
    let tls = TestTls::new();
    let [mut a, mut b, mut c] = [1, 1, 1].map(|calls| Service::ok(&tls, calls));
    let hosts = [&a, &b, &c].map(|service| service.authority.as_str());
    let mut deployment = Deployment::two_logins(&tls, &hosts);
    deployment.needs_none(&[FETCH], &hosts[2..]);
    deployment.list(
        "http-probe",
        json!({"default": [LOGIN_A, LOGIN_B, NO_LOGIN]}),
    );
    deployment.enable_egress();
    let broker = deployment.serving().await;

    for (service, login, token) in [(&mut a, LOGIN_A, TOKEN_A), (&mut b, LOGIN_B, TOKEN_B)] {
        service.assert_fetch(&broker, login).await;
        let heard = service.heard();
        let [heard] = heard.as_slice() else {
            panic!("one request for {login}");
        };
        assert!(heard.authorization == bearer(token), "{login}");
        assert!(heard.push.is_some(), "the push rides the picked login");
    }

    let uri = json!({"uri": format!("https://{}/items", c.authority)});
    let (unbound, _) = run(&broker.active(), FETCH, uri, None).await;
    assert_eq!(
        (
            unbound.result.outcome,
            unbound.result.error.as_deref(),
            c.api.finish()
        ),
        (
            Failed,
            Some("egress-unbound"),
            Err(ApiFailure::NoClientAccepted)
        ),
        "{NO_LOGIN} at {}",
        c.authority
    );
    assert!(c.heard().is_empty());
}

fn assert_recorded(captured: &CaptureLayer, span: &str, capability: &str, secrets: &str) {
    let denied = captured.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("decision.reason", "secret-unbound"),
        ],
    );
    let [record] = denied.as_slice() else {
        panic!("one refusal record: {}", captured.events_text());
    };
    assert_eq!(record.field("secret"), Some(secrets));
    assert_eq!(record.field("capability.id"), Some(capability));
    assert_eq!(record.field("decision.allowed"), Some("false"));
    assert_eq!(record.field("actor.id"), Some("reader"));
    let decision = record.field("decision.id").expect("a decision id");
    assert!(!decision.contains("localhost"), "{decision}");
    let traced = captured
        .spans()
        .into_iter()
        .filter(|(name, _)| *name == span)
        .map(|(_, fields)| fields)
        .collect::<String>();
    for part in ["secret-unbound", "reader", capability, secrets] {
        assert!(traced.contains(part), "{part}: {}", captured.spans_text());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_misspelled_default_sends_nothing_until_a_reload_fixes_it() {
    let tls = TestTls::new();
    let mut a = Service::ok(&tls, 1);
    let mut deployment = Deployment::new(&tls, &[&a.authority]);
    deployment.login(LOGIN_A, "service-a", &[FETCH, PURGE], &a.authority);
    deployment.list("http-probe", json!(["drn:secret:example/servce-a"]));
    let broker = deployment.serving().await;
    let captured = CaptureLayer::new();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));

    assert_eq!(visit(&broker, FETCH, &a.authority).await, refused(UNBOUND));

    assert!(a.heard().is_empty());
    drop(guard);
    assert_recorded(
        &captured,
        "broker.authorize",
        FETCH,
        "drn:secret:example/servce-a",
    );

    deployment.list("http-probe", json!([LOGIN_A]));
    deployment.reload(&broker).await;
    a.assert_fetch(&broker, LOGIN_A).await;
    assert!(a.authorizations() == [bearer(TOKEN_A)], "{LOGIN_A}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_missing_from_the_binding_sends_nothing_until_a_reload_adds_it() {
    let tls = TestTls::new();
    let a = Service::ok(&tls, 1);
    let mut deployment = Deployment::new(&tls, &[&a.authority]);
    deployment.login(LOGIN_A, "service-a", &[FETCH], &a.authority);
    deployment.list("http-probe", json!([LOGIN_A]));
    let broker = deployment.serving().await;

    assert_eq!(visit(&broker, PURGE, &a.authority).await, refused(UNBOUND));
    assert_eq!(a.authorizations(), []);

    deployment.secrets[0]["bindings"][0]["capabilities"] = json!([FETCH, PURGE]);
    deployment.reload(&broker).await;
    assert_eq!(visit(&broker, PURGE, &a.authority).await, (Succeeded, None));
    assert_eq!(a.authorizations(), [bearer(TOKEN_A)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn revoking_one_login_stops_that_service_only() {
    let tls = TestTls::new();
    let (a, b) = (Service::ok(&tls, 2), Service::ok(&tls, 2));
    let mut deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    let broker = deployment.serving().await;
    for service in [&a, &b] {
        assert_eq!(
            visit(&broker, FETCH, &service.authority).await,
            (Succeeded, None)
        );
    }

    deployment.policies.push_str(&format!(
        r#"@id("revoked") forbid(principal, action == Dekopon::Action::"secret.use",
            resource == Dekopon::Secret::"{LOGIN_B}");"#
    ));
    deployment.reload(&broker).await;

    assert_eq!(
        visit(&broker, FETCH, &b.authority).await,
        refused("this login isn't open to the person asking")
    );
    assert_eq!(b.authorizations(), [bearer(TOKEN_B)]);
    assert_eq!(visit(&broker, FETCH, &a.authority).await, (Succeeded, None));
    assert_eq!(a.authorizations(), [bearer(TOKEN_A), bearer(TOKEN_A)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_whose_material_is_gone_stops_that_service_only() {
    let tls = TestTls::new();
    let (a, b) = (Service::ok(&tls, 1), Service::ok(&tls, 1));
    let deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    fs::remove_file(deployment.root.path().join("service-b")).expect("drop one login's file");
    let broker = deployment.serving().await;

    let (broken, _) = run(
        &broker.active(),
        FETCH,
        json!({"uri": format!("https://{}/items", b.authority)}),
        None,
    )
    .await;

    assert_eq!(broken.result.outcome, Failed);
    assert_eq!(broken.result.error.as_deref(), Some("secret-resolution"));
    assert_eq!(
        broken.result.detail.expect("what to do next").message,
        dekopon_broker::LoginFailure::Permanent.to_string()
    );
    assert_eq!(b.authorizations(), []);
    assert_eq!(visit(&broker, FETCH, &a.authority).await, (Succeeded, None));
    assert_eq!(a.authorizations(), [bearer(TOKEN_A)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_login_is_used_beside_two_defaults_without_picking_one_of_them() {
    let tls = TestTls::new();
    let (a, b) = (Service::ok(&tls, 1), Service::ok(&tls, 1));
    let deployment = Deployment::two_logins(&tls, &[&a.authority, &b.authority]);
    let broker = deployment.serving().await;
    let to = |service: &Service| json!({"uri": format!("https://{}/items", service.authority)});

    let (named, _) = run(&broker.active(), FETCH, to(&b), Some(LOGIN_B)).await;
    assert_eq!(named.result.outcome, Succeeded);
    assert_eq!(b.authorizations(), [bearer(TOKEN_B)]);

    let captured = CaptureLayer::new();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let (elsewhere, _) = run(&broker.active(), FETCH, to(&a), Some(LOGIN_B)).await;
    drop(guard);
    assert_recorded(&captured, "broker.login", FETCH, LOGIN_B);
    assert_eq!(
        (
            elsewhere.result.outcome,
            elsewhere.result.detail.map(|detail| detail.message)
        ),
        refused(&format!(
            "{UNBOUND} for {}. {LOGIN_A} covers it.",
            a.authority
        ))
    );
    assert_eq!(a.authorizations(), []);
}

#[tokio::test(flavor = "multi_thread")]
async fn cli_probe_upper_without_web_access_runs_though_its_login_covers_only_cli_probe_count() {
    let tls = TestTls::new();
    let mut deployment = Deployment::new(&tls, &["localhost:9"]);
    deployment.login(LOGIN_A, "service-a", &[COUNT], "localhost:9");
    deployment.list("cli-probe", json!([LOGIN_A]));
    assert_eq!(deployment.checked().await, Checked::default());
    let broker = deployment.serving().await;

    let (result, printed) = run(&broker.active(), UPPER, json!({"text": "log"}), None).await;

    assert_eq!(result.result.outcome, Succeeded, "{result:?}");
    assert!(printed.contains("LOG"), "{printed}");
}

#[tokio::test]
async fn a_login_bound_to_a_command_without_web_access_is_refused_at_load() {
    for no_login in [false, true] {
        let mut deployment = Deployment::new(&TestTls::new(), &["localhost:9"]);
        if no_login {
            deployment.needs_none(&[UPPER], &["localhost:9"]);
        } else {
            deployment.login(LOGIN_A, "service-a", &[UPPER], "localhost:9");
        }
        deployment.write();

        let (candidate, report) = candidate_or_refusal(&deployment.config(), Mode::Boot).await;

        assert!(candidate.is_none());
        let [problem] = report.problems.as_slice() else {
            panic!("one problem: {report:?}");
        };
        let told = dekopon_core::error_chain(problem);
        assert!(told.contains("no HTTP authority"), "{told}");
    }
}

#[tokio::test]
async fn check_warns_of_a_command_whose_login_can_only_be_named() {
    let host = "localhost:9";
    let mut deployment = Deployment::new(&TestTls::new(), &[host]);
    deployment.login(LOGIN_A, "service-a", &[FETCH, PURGE], host);
    deployment.list("http-probe", json!({"pick": [LOGIN_A]}));

    let Checked { problems, refused } = deployment.checked().await;

    assert_eq!(problems, [], "the check still passes");
    let [warning] = refused.as_slice() else {
        panic!("one warning: {refused:?}");
    };
    assert_eq!(
        warning.to_string(),
        "REFUSED: agents.reader.credentials.http-probe has no default login for http-probe.fetch, \
         http-probe.purge, only picks; a call that names none uses the one pick open to the \
         person asking, and is refused when that is none or several: list a default or a \
         `sink: none` entry, or permit each person one"
    );

    deployment.list("http-probe", json!({"default": [LOGIN_A]}));
    assert_eq!(deployment.checked().await, Checked::default());
}

#[tokio::test]
async fn check_names_every_command_the_broker_would_refuse_and_none_once_fixed() {
    let hosts = ["localhost:9", "localhost:10", "localhost:11"];
    let refusal = |provider: &str, commands: &[&str], gap| CredentialWarning::Refused {
        agent: "reader".parse().expect("agent"),
        provider: provider.parse().expect("provider"),
        capabilities: commands
            .iter()
            .map(|command| command.parse().expect("capability"))
            .collect(),
        gap,
    };
    let mut deployment = Deployment::new(&TestTls::new(), &hosts);
    deployment.login(LOGIN_A, "service-a", &[FETCH], hosts[0]);
    deployment.login(LOGIN_B, "service-b", &[FETCH], hosts[1]);
    deployment.list("http-probe", json!({"default": [LOGIN_A, LOGIN_B]}));
    deployment.list("cli-probe", json!(["drn:secret:example/servce-a"]));

    let Checked {
        problems,
        refused: faults,
    } = deployment.checked().await;

    let [CredentialWarning::Unbound { secret, .. }] = problems.as_slice() else {
        panic!("only the misspelled default fails the check: {problems:?}");
    };
    assert_eq!(secret.as_str(), "drn:secret:example/servce-a");
    assert_eq!(
        faults,
        [
            refusal("cli-probe", &[COUNT], LoginGap::EveryHost),
            refusal("http-probe", &[PURGE], LoginGap::EveryHost),
            refusal(
                "http-probe",
                &[FETCH],
                LoginGap::Hosts(vec![hosts[2].to_owned()])
            ),
        ]
    );
    for (fault, command) in faults.iter().zip([COUNT, PURGE, FETCH]) {
        let told = fault.to_string();
        assert!(
            told.starts_with("REFUSED: ") && told.contains(command),
            "{told}"
        );
    }

    deployment.list("cli-probe", json!([]));
    assert_eq!(
        deployment.checked().await,
        Checked {
            problems: Vec::new(),
            refused: faults[1..].to_vec(),
        },
        "a refused command alone doesn't fail the check"
    );

    deployment.secrets[0]["bindings"][0]["capabilities"] = json!([FETCH, PURGE]);
    deployment.secrets[1]["bindings"][0]["capabilities"] = json!([FETCH, PURGE]);
    deployment.needs_none(&[FETCH, PURGE, COUNT], &hosts[2..]);
    deployment.secrets[2]["bindings"][0]["capabilities"] = json!([FETCH, PURGE]);
    deployment.secrets[2]["destinations"] = json!(hosts);
    deployment.secrets[2]["bindings"]
        .as_array_mut()
        .expect("bindings")
        .push(binding("count-no-login", "none", &[COUNT], &hosts));
    deployment.list(
        "http-probe",
        json!({"default": [LOGIN_A, LOGIN_B, NO_LOGIN]}),
    );
    deployment.list("cli-probe", json!([NO_LOGIN]));
    assert_eq!(deployment.checked().await, Checked::default());

    let broker = deployment.serving().await;
    let access: CredentialAccess = broker
        .active()
        .ready
        .credential_access
        .clone()
        .expect("a table");
    let table = access.to_string();
    for row in [
        format!("{FETCH}\tGET, DELETE\thttpBearer on {}", hosts[0]),
        format!("{FETCH}\tGET, DELETE\thttpBearer on {}", hosts[1]),
        format!("{FETCH}\tGET, DELETE\tnone on {}", hosts[2]),
    ] {
        assert!(table.contains(&row), "{row}: {table}");
    }
}

pub(crate) mod aws;
mod exchange;
mod sites;
mod tool_lists;
