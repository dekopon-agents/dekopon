#![allow(clippy::disallowed_methods)]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use async_trait::async_trait;
use dekopon_broker::{
    AssetInvocationResult, Attestation, AttestorGrant, Broker, BrokerBuildError, BrokerLimits,
    ConstraintSet, CredentialProblem, CredentialRole, CredentialWarning, LoginGap, PolicyEngine,
    PolicyWorld, SecretCatalog, SecretMaterial, SecretResolutionError, SecretResolver,
    SecretUseBinding,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry, CommandRunOutcome,
};
use dekopon_broker_protocol::{AskedRequest, SendQuestion};
use dekopon_capability::{
    HttpPathRule,
    InvocationOutcome::{Denied, Succeeded},
};
use dekopon_core::{
    AttestedSubject, CapabilityId, InvocationId, SecretDrn, SecretSinkKind, SecretUseProposal,
};
use dekopon_test_support::{LoopbackServer, provider_fixture};
use serde_json::{Value, json};

use super::{
    audit_capture, audit_records,
    broker::{
        caller_subject, callers, catalog, credentials, direct_peer, invoke_printing,
        loopback_constraints, principal, request, secret_binding, service_context, session, set,
    },
};

const APP_A: &str = "drn:secret:example/app-a";
const APP_B: &str = "drn:secret:example/app-b";
const LOGIN: &str = "drn:secret:example/login";
const RUNNER: &str = "drn:secret:example/runner";
const NOWHERE: &str = "drn:secret:example/nowhere";
const TOKEN: &str = "fixture-token-never-visible";
const PATH: &str = "/private/repository";
const FETCH: &str = "http-probe.fetch";
const PURGE: &str = "http-probe.purge";
const ANY_SECRET: &str =
    r#"@id("any-secret") permit(principal, action == Dekopon::Action::"secret.use", resource);"#;

fn drn(value: &str) -> SecretDrn {
    value.parse().expect("secret DRN")
}

fn bearer(secret: &str) -> SecretUseProposal {
    SecretUseProposal::HttpBearer {
        secret: drn(secret),
    }
}

fn reply(status: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn token(secret: &str) -> String {
    format!("{TOKEN}-{}", secret.replace([':', '/'], "-"))
}

#[derive(Debug)]
struct TokenPerLogin;

#[async_trait]
impl SecretResolver for TokenPerLogin {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        Ok(SecretMaterial::new(token(secret.as_str()).into_bytes()))
    }
}

fn private_upstream(calls: usize, body: &'static str) -> LoopbackServer {
    LoopbackServer::answering(calls, move |request| {
        let request = String::from_utf8_lossy(request).to_lowercase();
        if request.contains(&format!("authorization: bearer {TOKEN}")) {
            reply("200 OK", body)
        } else {
            reply(
                "401 Unauthorized",
                r#"{"message":"Requires authentication"}"#,
            )
        }
    })
}

struct Setup {
    people: Vec<&'static str>,
    credentials: Value,
    secret_policy: String,
    bindings: Vec<SecretUseBinding>,
    profile: Option<SecretDrn>,
    subscriptions: BTreeSet<SecretDrn>,
}

impl Setup {
    fn new(authority: &str, credentials: Value) -> Self {
        Self {
            people: vec!["caller"],
            credentials,
            secret_policy: String::new(),
            bindings: vec![secret_binding("app-a", APP_A, authority, PATH)],
            profile: None,
            subscriptions: BTreeSet::new(),
        }
    }

    fn with_fetch_profile(mut self, profile: &str) -> Self {
        self.profile = Some(drn(profile));
        self
    }

    fn with_policy(mut self, policy: &str) -> Self {
        self.secret_policy = policy.to_owned();
        self
    }

    fn with_bindings(mut self, bindings: impl IntoIterator<Item = SecretUseBinding>) -> Self {
        self.bindings.extend(bindings);
        self
    }

    fn with_persona(mut self, authority: &str) -> Self {
        self.bindings.extend([
            SecretUseBinding {
                sink: SecretSinkKind::VmPrecondition,
                allowed_methods: vec!["GET".to_owned()],
                ..secret_binding("login", LOGIN, authority, PATH)
            },
            secret_binding("runner", RUNNER, authority, PATH),
        ]);
        self
    }

    async fn build(self, authority: &str) -> Result<Broker, BrokerBuildError> {
        self.build_allowing(authority, &[authority]).await
    }

    async fn build_allowing(
        self,
        authority: &str,
        hosts: &[&str],
    ) -> Result<Broker, BrokerBuildError> {
        let constraints = || {
            let mut constraints = loopback_constraints(authority);
            constraints
                .http
                .as_mut()
                .expect("HTTP constraints")
                .allowed_hosts = hosts.iter().map(|host| (*host).to_owned()).collect();
            constraints
        };
        dekopon_broker_host::enable_test_component_memoization();
        let registry = BrokerProviderRegistry::load(
            [provider_fixture("http-probe-provider.wasm")],
            BrokerHostLimits::default(),
        )
        .await
        .expect("HTTP provider fixture loads");
        let mut purge = constraints();
        purge
            .http
            .as_mut()
            .expect("HTTP constraints")
            .allowed_methods = vec!["GET".to_owned(), "DELETE".to_owned()];
        let fetch = ConstraintSet {
            egress_profile: self
                .profile
                .clone()
                .map(|drn| dekopon_broker::EgressProfile { drn }),
            ..set("http-probe", constraints())
        };
        self.over(
            registry,
            [(FETCH, fetch), (PURGE, set("http-probe", purge))],
        )
    }

    fn over<const N: usize>(
        self,
        registry: BrokerProviderRegistry,
        sets: [(&str, ConstraintSet); N],
    ) -> Result<Broker, BrokerBuildError> {
        let world = PolicyWorld::new(
            self.people.iter().copied().map(principal),
            sets.iter().map(|(capability, set)| {
                (
                    capability.parse().expect("capability"),
                    set.provider.clone(),
                )
            }),
        )
        .expect("world")
        .with_secrets(
            [APP_A, APP_B, LOGIN, RUNNER]
                .map(drn)
                .into_iter()
                .chain(self.bindings.iter().map(|binding| binding.secret.clone())),
        );
        let policies = format!(
            r#"@id("prompt") permit(principal,
                action == Dekopon::Action::"agent.prompt", resource)
                when {{ context.via == "gateway" }};
            @id("capabilities") permit(principal,
                action in [{}], resource)
                when {{ ["reader", "archivist"].contains(context.agent) }};
            {}"#,
            sets.each_ref()
                .map(|(capability, _)| format!(r#"Dekopon::Action::"{capability}""#))
                .join(", "),
            self.secret_policy
        );
        Broker::new(
            registry,
            principal("broker-test"),
            PolicyEngine::new(&policies, &world).expect("policies validate"),
            catalog(sets).with_agent_credentials(credentials(self.credentials)),
            callers(self.people),
            BrokerLimits::default(),
        )?
        .with_secret_catalog(
            SecretCatalog::new(self.bindings, Arc::new(TokenPerLogin))?
                .with_subscription_profiles(self.subscriptions),
        )
    }
}

async fn call(
    broker: &Broker,
    agent: &str,
    capability: &str,
    authority: &str,
    secret_use: Option<SecretUseProposal>,
) -> (AssetInvocationResult, String) {
    call_as(
        broker,
        "caller",
        agent,
        capability,
        (authority, PATH),
        secret_use,
    )
    .await
}

async fn call_as(
    broker: &Broker,
    person: &str,
    agent: &str,
    capability: &str,
    (authority, path): (&str, &str),
    secret_use: Option<SecretUseProposal>,
) -> (AssetInvocationResult, String) {
    let mut invocation = request(
        &format!("invoke-{agent}"),
        capability,
        json!({ "uri": format!("http://{authority}{path}") }),
    );
    invocation.secret_use = secret_use;
    invoke_printing(broker, person, agent, invocation)
        .await
        .expect("the call is accounted")
}

fn status(stdout: &str) -> Value {
    serde_json::from_str::<Value>(stdout).expect("the probe prints JSON")["status"].clone()
}

fn assert_secret_denied(result: &AssetInvocationResult, case: &str) {
    assert_eq!(result.result.outcome, Denied, "{case}");
    assert_eq!(
        result.result.error.as_deref(),
        Some("secret-denied"),
        "{case}"
    );
}

fn message(result: AssetInvocationResult) -> Option<String> {
    result.result.detail.map(|detail| detail.message)
}

fn assert_unbound(result: &AssetInvocationResult, told: &str) {
    assert_eq!(result.result.outcome, Denied, "{result:?}");
    assert_eq!(result.result.error.as_deref(), Some("secret-unbound"));
    assert_eq!(
        result
            .result
            .detail
            .as_ref()
            .map(|detail| detail.message.as_str()),
        Some(told)
    );
}

// No git provider is fetched for tests, so the http-probe component stands in for `git.fetch`.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_agent_listing_the_credential_fetches_a_private_path_through_the_test_component_standing_in_for_git_fetch()
 {
    let upstream = private_upstream(2, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let broker = Setup::new(
        &authority,
        json!({ "archivist": { "http-probe": [APP_A] } }),
    )
    .build(&authority)
    .await
    .expect("broker");

    let (listed, stdout) = call(&broker, "archivist", FETCH, &authority, None).await;
    assert_eq!(listed.result.outcome, Succeeded);
    assert_eq!(status(&stdout), 200);
    assert!(
        upstream
            .request_text()
            .contains(&format!("authorization: Bearer {TOKEN}"))
    );

    let (unlisted, stdout) = call(&broker, "reader", FETCH, &authority, None).await;
    assert_eq!(unlisted.result.outcome, Succeeded);
    assert_eq!(
        status(&stdout),
        401,
        "the upstream refuses the bare request"
    );
    assert!(!upstream.request_text().contains("authorization:"));
    assert!(upstream.recorded().is_empty(), "one request a call");
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_agent_listing_the_credential_reads_through_the_released_gh_component() {
    const READ: &str = "gh.user.read";
    let upstream = private_upstream(2, r#"{"login":"octocat"}"#);
    let authority = upstream.authority().to_owned();
    let registry = BrokerProviderRegistry::load_with_options(
        [provider_fixture("gh-provider.wasm")],
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            provider_settings: Arc::new(
                [(
                    "gh".parse().expect("provider"),
                    json!({ "baseUrl": format!("http://{authority}") }).to_string(),
                )]
                .into(),
            ),
            ..Default::default()
        },
    )
    .await
    .expect("the released gh component loads");
    let mut setup = Setup::new(&authority, json!({ "archivist": { "gh": [APP_A] } }));
    setup.bindings = vec![SecretUseBinding {
        capabilities: [READ.parse().expect("capability")].into(),
        ..secret_binding("app-a", APP_A, &authority, "/users/octocat")
    }];
    let broker = setup
        .over(
            registry,
            [(READ, set("gh", loopback_constraints(&authority)))],
        )
        .expect("broker");

    for (agent, outcome, authorized) in [
        ("archivist", Succeeded, true),
        (
            "reader",
            dekopon_capability::InvocationOutcome::Failed,
            false,
        ),
    ] {
        let (result, stdout) = invoke_printing(
            &broker,
            "caller",
            agent,
            request(
                &format!("invoke-gh-{agent}"),
                READ,
                json!({ "login": "octocat" }),
            ),
        )
        .await
        .expect("the read is accounted");
        assert_eq!(result.result.outcome, outcome, "{agent}: {result:?}");
        assert_eq!(stdout.contains("octocat"), authorized, "{agent}: {stdout}");
        let wire = upstream.request_text();
        assert!(
            wire.starts_with("GET /users/octocat HTTP/1.1\r\n"),
            "{wire}"
        );
        assert_eq!(
            wire.contains(&format!("authorization: Bearer {TOKEN}")),
            authorized,
            "{agent}"
        );
        assert_eq!(wire.contains("authorization:"), authorized, "{agent}");
    }
    assert!(upstream.recorded().is_empty(), "one request a call");
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_with_no_override_and_no_default_transacts_unauthenticated() {
    let upstream = private_upstream(1, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let broker = Setup::new(&authority, json!({}))
        .with_policy(ANY_SECRET)
        .build(&authority)
        .await
        .expect("broker");

    let (result, stdout) = call(&broker, "reader", FETCH, &authority, None).await;

    assert_eq!(result.result.outcome, Succeeded);
    assert_eq!(status(&stdout), 401);
    assert!(!upstream.request_text().contains("authorization:"));
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unlisted_credential_is_refused_exactly_as_an_unknown_one_under_an_any_secret_permit() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    let broker = Setup::new(
        &authority,
        json!({ "archivist": { "http-probe": [APP_A] }, "reader": { "http-probe": [] } }),
    )
    .with_policy(ANY_SECRET)
    .build(&authority)
    .await
    .expect("broker");
    let (audit, _guard) = audit_capture();
    let mut refusals = Vec::new();
    for (id, secret) in [("invoke-unlisted", APP_A), ("invoke-unknown", NOWHERE)] {
        let mut invocation = request(
            id,
            FETCH,
            json!({ "uri": format!("http://{authority}{PATH}") }),
        );
        invocation.secret_use = Some(bearer(secret));
        let (result, _) = invoke_printing(&broker, "caller", "reader", invocation)
            .await
            .expect("the refusal is accounted");
        assert_secret_denied(&result, secret);
        let mut refusal = serde_json::to_value(&result.result).expect("result serializes");
        assert_eq!(refusal["invocation"], id);
        assert_eq!(
            refusal["detail"]["message"],
            format!("{secret} can't be used here.")
        );
        refusal["invocation"] = json!(null);
        refusal["detail"]["message"] = json!(null);
        refusals.push(refusal);
    }
    assert_eq!(refusals[0], refusals[1]);
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
    assert!(
        !audit.spans_text().contains("drn:secret:example/"),
        "the refusal span names neither credential"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lone_pick_is_spent_named_or_not_and_only_by_the_agent_that_lists_it() {
    let upstream = private_upstream(2, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let broker = Setup::new(
        &authority,
        json!({
            "archivist": { "http-probe": { "pick": [APP_A] } },
            "reader": { "http-probe": [] },
        }),
    )
    .with_policy(ANY_SECRET)
    .build(&authority)
    .await
    .expect("broker");

    let (_, unnamed) = call(&broker, "archivist", FETCH, &authority, None).await;
    assert_eq!(status(&unnamed), 200);
    let (_, named) = call(&broker, "archivist", FETCH, &authority, Some(bearer(APP_A))).await;
    assert_eq!(status(&named), 200);
    for secret in [APP_A, APP_B, NOWHERE] {
        let (refused, _) = call(&broker, "reader", FETCH, &authority, Some(bearer(secret))).await;
        assert_secret_denied(&refused, secret);
        assert_eq!(
            message(refused),
            Some(format!("{secret} can't be used here.")),
            "an agent with no login goes bare, so it isn't told to leave the name out"
        );
    }
    assert_eq!(upstream.recorded().len(), 2);
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_the_default_does_not_bind_never_falls_through_to_a_pick() {
    let upstream = private_upstream(1, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let mut setup = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "default": [APP_A], "pick": [APP_B] } } }),
    )
    .with_policy(ANY_SECRET);
    setup.bindings = vec![
        SecretUseBinding {
            capabilities: [PURGE.parse().expect("capability")].into(),
            ..secret_binding("app-a", APP_A, &authority, PATH)
        },
        secret_binding("app-b", APP_B, &authority, PATH),
    ];
    let broker = setup.build(&authority).await.expect("broker");

    let (unnamed, _) = call(&broker, "reader", FETCH, &authority, None).await;
    assert_unbound(&unnamed, "this command's login isn't set up here");
    let (_, named) = call(&broker, "reader", FETCH, &authority, Some(bearer(APP_B))).await;
    assert_eq!(status(&named), 200);
    assert_eq!(upstream.recorded().len(), 1);
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_a_person_cannot_use_is_refused_alike_and_they_hear_when_to_leave_it_out() {
    let leave_out = ". Leave out --secret: this chat has a login for httpprobe.";
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    for (list, told) in [
        (json!({ "pick": [APP_B] }), "."),
        (json!({ "default": [APP_A], "pick": [APP_B] }), leave_out),
        (json!({ "default": [LOGIN], "pick": [APP_B] }), "."),
    ] {
        let broker = Setup::new(&authority, json!({ "reader": { "http-probe": list } }))
            .with_bindings([
                secret_binding("app-b", APP_B, &authority, PATH),
                SecretUseBinding {
                    sink: SecretSinkKind::Nothing,
                    ..secret_binding("no-login", LOGIN, &authority, PATH)
                },
            ])
            .build(&authority)
            .await
            .expect("broker");
        let (audit, _guard) = audit_capture();

        for secret in [APP_B, RUNNER, NOWHERE] {
            let (refused, _) =
                call(&broker, "reader", FETCH, &authority, Some(bearer(secret))).await;
            assert_secret_denied(&refused, told);
            assert_eq!(
                message(refused),
                Some(format!("{secret} can't be used here{told}"))
            );
        }
        let records = audit_records(&audit, ("invocation.id", "invoke-reader"));
        assert_eq!(records[0].field("secret"), Some(APP_B), "{records:?}");
        assert_eq!(records[0].field("decision.reason"), Some("secret-denied"));
    }
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn defaults_overlap_only_where_they_share_a_capability_and_a_host() {
    let authority = "127.0.0.1:9";
    let setup = |host: &str, capability: &str, sink| {
        Setup::new(
            authority,
            json!({ "reader": { "http-probe": { "default": [APP_A, APP_B] } } }),
        )
        .with_bindings([SecretUseBinding {
            capabilities: [capability.parse().expect("capability")].into(),
            sink,
            ..secret_binding("app-b", APP_B, host, PATH)
        }])
    };
    for (host, capability, sink, overlaps) in [
        ("127.0.0.1:9", FETCH, SecretSinkKind::HttpBearer, true),
        ("127.0.0.1:9", FETCH, SecretSinkKind::Nothing, true),
        ("127.0.0.1:10", FETCH, SecretSinkKind::HttpBearer, false),
        ("127.0.0.1:9", PURGE, SecretSinkKind::HttpBearer, false),
    ] {
        let built = setup(host, capability, sink)
            .build_allowing(authority, &["127.0.0.1:9", "127.0.0.1:10"])
            .await;
        assert_eq!(
            matches!(built, Err(BrokerBuildError::Credentials { .. })),
            overlaps,
            "{capability} {sink} on {host}: {:?}",
            built.err()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cedar_sees_each_login_picked_by_host_as_a_default() {
    let (a, b) = (
        private_upstream(1, r#"{"ok":true}"#),
        private_upstream(1, r#"{"ok":true}"#),
    );
    let broker = Setup::new(
        a.authority(),
        json!({ "reader": { "http-probe": { "default": [APP_A, APP_B] } } }),
    )
    .with_policy(&format!(
        r#"{ANY_SECRET}
        @id("fence") forbid(principal, action == Dekopon::Action::"secret.use", resource)
        unless {{ context.selection == "default" }};"#
    ))
    .with_bindings([secret_binding("app-b", APP_B, b.authority(), PATH)])
    .build_allowing(a.authority(), &[a.authority(), b.authority()])
    .await
    .expect("broker");
    let (audit, _guard) = audit_capture();

    for upstream in [&a, &b] {
        let (_, sent) = call(&broker, "reader", FETCH, upstream.authority(), None).await;
        assert_eq!(status(&sent), 200);
    }

    let picked = audit_records(&audit, ("decision.point", "secret.use"))
        .iter()
        .map(|record| record.field("secret").map(str::to_owned))
        .collect::<Vec<_>>();
    assert_eq!(picked, [Some(APP_A.to_owned()), Some(APP_B.to_owned())]);
    a.join();
    b.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_listed_default_cedar_denies_refuses_the_call_instead_of_sending_it_bare() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    let broker = Setup::new(&authority, json!({ "reader": { "http-probe": [APP_A] } }))
        .with_policy(
            r#"@id("no-app-a") forbid(principal, action == Dekopon::Action::"secret.use",
                resource == Dekopon::Secret::"drn:secret:example/app-a");"#,
        )
        .build(&authority)
        .await
        .expect("broker");

    let (refused, _) = call(&broker, "reader", FETCH, &authority, None).await;

    assert_secret_denied(&refused, "a denied default");
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn each_use_reaches_cedar_with_its_own_selection() {
    for (case, proposal, selections) in [
        ("a named default", Some(bearer(APP_A)), &["default"][..]),
        ("a pick", Some(bearer(APP_B)), &["proposed"]),
        (
            "a persona and its runner",
            Some(vm_proposal(APP_A)),
            &["proposed", "default"],
        ),
    ] {
        for admitted in [&["default"][..], &["proposed"], &["proposed", "default"]] {
            let upstream = private_upstream(1, r#"{"ok":true}"#);
            let authority = upstream.authority().to_owned();
            let policy = format!(
                r#"{ANY_SECRET}
                @id("fence") forbid(principal, action == Dekopon::Action::"secret.use", resource)
                unless {{ {}.contains(context.selection) }};"#,
                json!(admitted)
            );
            let broker = Setup::new(
                &authority,
                json!({ "reader": { "http-probe": { "default": [APP_A], "pick": [APP_B, LOGIN] } } }),
            )
            .with_policy(&policy)
            .with_bindings([secret_binding("app-b", APP_B, &authority, PATH)])
            .with_persona(&authority)
            .build(&authority)
            .await
            .expect("broker");
            let (audit, _guard) = audit_capture();

            let (result, _) = call(&broker, "reader", FETCH, &authority, proposal.clone()).await;

            let records = audit_records(&audit, ("invocation.id", "invoke-reader"));
            let expected = selections
                .iter()
                .all(|selection| admitted.contains(selection));
            assert_eq!(
                records[0].field("decision.allowed"),
                Some(if expected { "true" } else { "false" }),
                "{case} under {admitted:?}: {records:?}"
            );
            if !expected {
                assert_secret_denied(&result, case);
                assert!(upstream.recorded().is_empty());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_deployment_permit_only_a_listed_default_is_admitted() {
    let upstream = private_upstream(1, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let broker = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "default": [APP_A], "pick": [APP_B, LOGIN] } } }),
    )
    .with_bindings([secret_binding("app-b", APP_B, &authority, PATH)])
    .with_persona(&authority)
    .build(&authority)
    .await
    .expect("broker");
    let (audit, _guard) = audit_capture();

    let (_, admitted) = call(&broker, "reader", FETCH, &authority, None).await;
    assert_eq!(status(&admitted), 200);
    let records = audit_records(&audit, ("invocation.id", "invoke-reader"));
    assert_eq!(
        records[0].field("policy.ids"),
        Some("capabilities,dekopon-broker-default-secret-use")
    );
    for proposal in [bearer(APP_B), vm_proposal(APP_A)] {
        let case = format!("{proposal:?}");
        let (refused, _) = call(&broker, "reader", FETCH, &authority, Some(proposal)).await;
        assert_secret_denied(&refused, &case);
    }
    upstream.join();
}

fn vm_proposal(runner: &str) -> SecretUseProposal {
    SecretUseProposal::VmPreconditions {
        secret: drn(runner),
        preconditions: vec![dekopon_core::VmPrecondition {
            name: "site".into(),
            secret: drn(LOGIN),
            site: None,
        }],
    }
}

fn vm_proposal_on_default() -> SecretUseProposal {
    SecretUseProposal::VmPreconditionsWithDefault {
        preconditions: vec![dekopon_core::VmPrecondition {
            name: "site".into(),
            secret: drn(LOGIN),
            site: None,
        }],
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vm_login_without_a_default_bearer_is_told_to_name_the_runner() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    let elsewhere = "127.0.0.1:10";
    let app_b = |sink, host: &str| SecretUseBinding {
        sink,
        basic_username: (sink == SecretSinkKind::HttpBasic).then(|| "user-a".to_owned()),
        ..secret_binding("app-b", APP_B, host, PATH)
    };
    for (case, list, binding, listed) in [
        (
            "nothing listed",
            json!({}),
            app_b(SecretSinkKind::HttpBearer, &authority),
            None,
        ),
        (
            "a default for another capability",
            json!({ "default": [APP_B], "pick": [LOGIN, RUNNER] }),
            SecretUseBinding {
                capabilities: [PURGE.parse().expect("capability")].into(),
                ..app_b(SecretSinkKind::HttpBearer, &authority)
            },
            Some(APP_B),
        ),
        (
            "a Basic default",
            json!({ "default": [APP_B], "pick": [LOGIN, RUNNER] }),
            app_b(SecretSinkKind::HttpBasic, &authority),
            Some(APP_B),
        ),
        (
            "a default that sends nothing",
            json!({ "default": [APP_B], "pick": [LOGIN, RUNNER] }),
            app_b(SecretSinkKind::Nothing, &authority),
            Some(APP_B),
        ),
        (
            "a default for each host",
            json!({ "default": [APP_A, APP_B], "pick": [LOGIN, RUNNER] }),
            app_b(SecretSinkKind::HttpBearer, elsewhere),
            Some("drn:secret:example/app-a,drn:secret:example/app-b"),
        ),
    ] {
        let broker = Setup::new(&authority, json!({ "reader": { "http-probe": list } }))
            .with_policy(ANY_SECRET)
            .with_bindings([binding])
            .with_persona(&authority)
            .build_allowing(&authority, &[&authority, elsewhere])
            .await
            .expect("broker");
        let (audit, _guard) = audit_capture();

        let proposal = Some(vm_proposal_on_default());
        let (refused, _) = call(&broker, "reader", FETCH, &authority, proposal).await;

        assert_unbound(
            &refused,
            "no default login for the runner: name the runner's secret with --secret",
        );
        let records = audit_records(&audit, ("invocation.id", "invoke-reader"));
        assert_eq!(records[0].field("secret"), listed, "{case}: {records:?}");
        assert_eq!(records[0].field("decision.reason"), Some("secret-unbound"));
    }
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_runner_does_not_open_a_vm_login_and_the_refusal_names_its_slot() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    for pick in [json!([LOGIN]), json!([])] {
        let broker = Setup::new(
            &authority,
            json!({ "reader": { "http-probe": { "default": [RUNNER], "pick": pick } } }),
        )
        .with_persona(&authority)
        .build(&authority)
        .await
        .expect("broker");
        for proposal in [vm_proposal_on_default(), vm_proposal(RUNNER)] {
            let case = format!("{proposal:?}");
            let (refused, _) = call(&broker, "reader", FETCH, &authority, Some(proposal)).await;
            assert_secret_denied(&refused, &case);
            assert_eq!(
                message(refused).as_deref(),
                Some("site: this login can't be used here (retryable=false)"),
                "{case}"
            );
        }
    }
    assert!(upstream.recorded().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_runner_and_login_each_need_a_listing_and_a_permit() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    let persona_only = r#"@id("persona") permit(principal, action == Dekopon::Action::"secret.use",
        resource == Dekopon::Secret::"drn:secret:example/login");"#;
    for (policy, pick) in [
        (persona_only, vec![LOGIN, RUNNER]),
        (ANY_SECRET, vec![LOGIN]),
        (ANY_SECRET, vec![RUNNER]),
    ] {
        let broker = Setup::new(
            &authority,
            json!({ "reader": { "http-probe": { "pick": pick } } }),
        )
        .with_policy(policy)
        .with_persona(&authority)
        .build(&authority)
        .await
        .expect("broker");
        let (refused, _) = call(
            &broker,
            "reader",
            FETCH,
            &authority,
            Some(vm_proposal(RUNNER)),
        )
        .await;
        assert_secret_denied(&refused, policy);
    }
    assert!(upstream.recorded().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_human_and_a_service_hold_no_credential_and_stay_denied() {
    let authority = "127.0.0.1:9";
    let broker = Setup::new(authority, json!({ "reader": { "http-probe": [APP_A] } }))
        .with_policy(ANY_SECRET)
        .build(authority)
        .await
        .expect("broker");
    let human = dekopon_broker::AuthenticatedContext::new(
        principal("caller"),
        dekopon_core::Actor::Human {
            principal: principal("caller"),
        },
    )
    .expect("human context");
    for (peer, name) in [(human, "human"), (service_context("caller"), "service")] {
        for (form, secret_use) in [("bare", None), ("named", Some(bearer(APP_A)))] {
            let mut invocation = request(
                &format!("invoke-{name}-{form}"),
                FETCH,
                json!({ "uri": format!("http://{authority}{PATH}") }),
            );
            invocation.secret_use = secret_use;
            let result = broker
                .invoke(&peer, None, None, invocation, Default::default())
                .await
                .expect("the direct call is accounted");
            assert_eq!(result.result.outcome, Denied, "{name} {form}");
        }
    }
    let direct = direct_peer("caller", "reader");
    assert!(broker.capabilities(&direct).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn every_credential_list_problem_is_refused_together() {
    let authority = "127.0.0.1:9";
    let reader = || "reader".parse().expect("agent");
    let provider = || "http-probe".parse().expect("provider");
    let fetch = || FETCH.parse::<CapabilityId>().expect("capability");
    let basic = |id: &str, username: &str| SecretUseBinding {
        sink: SecretSinkKind::HttpBasic,
        basic_username: Some(username.to_owned()),
        ..secret_binding(id, LOGIN, authority, PATH)
    };
    let Err(BrokerBuildError::Credentials { problems }) = Setup::new(
        authority,
        json!({
            "reader": {
                "http-probe": { "default": [APP_A, APP_B], "pick": [LOGIN] },
                "absent": [],
            }
        }),
    )
    .with_bindings([
        secret_binding("app-b", APP_B, authority, PATH),
        basic("user-a", "user-a"),
        basic("user-b", "user-b"),
    ])
    .build(authority)
    .await
    else {
        panic!("a list with three problems must not serve");
    };
    assert_eq!(
        problems,
        [
            CredentialProblem::UnknownProvider {
                agent: reader(),
                provider: "absent".parse().expect("provider"),
            },
            CredentialProblem::OverlappingDefaults {
                agent: reader(),
                provider: provider(),
                secrets: vec![drn(APP_A), drn(APP_B)],
                capabilities: vec![fetch()],
                hosts: vec![authority.to_owned()],
            },
            CredentialProblem::AmbiguousCredential {
                agent: reader(),
                provider: provider(),
                secret: drn(LOGIN),
                capabilities: vec![fetch()],
            },
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_credential_table_warns_of_each_entry_nothing_can_use() {
    let authority = "127.0.0.1:9";
    let access = Setup::new(
        authority,
        json!({ "reader": { "http-probe": { "default": [LOGIN], "pick": [APP_B], "egress": [APP_B] } } }),
    )
    .with_persona(authority)
    .build(authority)
    .await
    .expect("warnings do not refuse the broker")
    .credential_access();
    let unbound = |role, secret| CredentialWarning::Unbound {
        agent: "reader".parse().expect("agent"),
        provider: "http-probe".parse().expect("provider"),
        role,
        secret: drn(secret),
    };
    assert_eq!(
        access.warnings,
        [
            unbound(CredentialRole::Default, LOGIN),
            unbound(CredentialRole::Pick, APP_B),
            unbound(CredentialRole::Egress, APP_B),
            CredentialWarning::Refused {
                agent: "reader".parse().expect("agent"),
                provider: "http-probe".parse().expect("provider"),
                capabilities: [FETCH, PURGE]
                    .map(|capability| capability.parse().expect("capability"))
                    .to_vec(),
                gap: LoginGap::EveryHost,
            },
            CredentialWarning::Unlisted { secret: drn(APP_A) },
            CredentialWarning::Unlisted {
                secret: drn(RUNNER)
            },
        ]
    );
    assert_eq!(
        access.uncredentialed[0]
            .capabilities
            .iter()
            .collect::<BTreeSet<_>>(),
        [FETCH, PURGE]
            .map(|capability| capability.parse::<CapabilityId>().expect("capability"))
            .iter()
            .collect()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_egress_login_counts_as_usable_only_through_the_profiles_capability_and_sink() {
    let authority = "127.0.0.1:9";
    let egress = |binding: SecretUseBinding| {
        Setup::new(
            authority,
            json!({ "reader": { "http-probe": { "default": [APP_A], "egress": [APP_B] } } }),
        )
        .with_fetch_profile(APP_B)
        .with_bindings([binding])
    };
    let profile_binding = |capability: &str| SecretUseBinding {
        sink: SecretSinkKind::VmEgressProfile,
        capabilities: [capability.parse().expect("capability")].into(),
        ..secret_binding("app-b", APP_B, authority, PATH)
    };
    let mut subscription = egress(SecretUseBinding {
        capabilities: [PURGE.parse().expect("capability")].into(),
        ..secret_binding("app-b", APP_B, authority, PATH)
    });
    subscription.subscriptions.insert(drn(APP_B));
    let unbound = |access: dekopon_broker::CredentialAccess| {
        access
            .warnings
            .into_iter()
            .filter(|warning| matches!(warning, CredentialWarning::Unbound { .. }))
            .collect::<Vec<_>>()
    };

    for (case, setup) in [
        ("its own capability", egress(profile_binding(FETCH))),
        ("a subscription source", subscription),
    ] {
        let access = setup
            .build(authority)
            .await
            .expect("broker")
            .credential_access();
        assert_eq!(unbound(access), [], "{case}");
    }
    let access = egress(profile_binding(PURGE))
        .build(authority)
        .await
        .expect("an unbound entry warns and serves")
        .credential_access();
    assert_eq!(
        unbound(access),
        [CredentialWarning::Unbound {
            agent: "reader".parse().expect("agent"),
            provider: "http-probe".parse().expect("provider"),
            role: CredentialRole::Egress,
            secret: drn(APP_B),
        }]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_egress_login_bound_twice_for_one_capability_is_refused() {
    let authority = "127.0.0.1:9";
    let Err(BrokerBuildError::Credentials { problems }) = Setup::new(
        authority,
        json!({ "reader": { "http-probe": { "default": [APP_A], "egress": [APP_B] } } }),
    )
    .with_fetch_profile(APP_B)
    .with_bindings([
        secret_binding("app-b", APP_B, authority, PATH),
        SecretUseBinding {
            sink: SecretSinkKind::HttpBot,
            ..secret_binding("app-b-bot", APP_B, authority, PATH)
        },
    ])
    .build(authority)
    .await
    else {
        panic!("an ambiguous egress login must not serve");
    };
    assert_eq!(
        problems,
        [CredentialProblem::AmbiguousCredential {
            agent: "reader".parse().expect("agent"),
            provider: "http-probe".parse().expect("provider"),
            secret: drn(APP_B),
            capabilities: vec![FETCH.parse().expect("capability")],
        }]
    );
}

const SUPPORT: &str = "drn:secret:tracker/support";
const AUDIT: &str = "drn:secret:tracker/audit";
const SITE: &str = "drn:secret:tracker/site";
const LISTS_LOGINS: &str = "`--help` lists the logins you hold for this command.";
const YOU_HOLD: &str =
    "Logins you hold for `httpprobe`. The broker sends them; you never see a key.\n";

fn permit_login(person: &str, secret: &str) -> String {
    let id = secret.replace([':', '/'], "-");
    format!(
        r#"@id("{person}-{id}") permit(principal == Dekopon::Principal::"{person}",
            action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{secret}");
        "#
    )
}

fn forbid_login(person: &str, secret: &str) -> String {
    permit_login(person, secret)
        .replace("permit(", "forbid(")
        .replace("@id(\"", "@id(\"no-")
}

async fn help(broker: &Broker, person: &str, agent: &str) -> String {
    let outcome = broker
        .run_command(
            &session(person, agent),
            None,
            None,
            "httpprobe",
            &["--help".to_owned()],
            false,
        )
        .await
        .expect("help renders");
    let CommandRunOutcome::Rendered {
        stdout, status: 0, ..
    } = outcome
    else {
        panic!("{outcome:?}");
    };
    stdout
}

fn held(page: &str) -> Option<&str> {
    page.find("Logins you hold").map(|start| &page[start..])
}

#[tokio::test(flavor = "multi_thread")]
async fn aws_defaults_and_picks_are_named_only_for_people_who_can_use_them() {
    let authority = "127.0.0.1:9";
    let aws = |id, secret| SecretUseBinding {
        sink: SecretSinkKind::AwsSigV4,
        ..secret_binding(id, secret, authority, "/reports")
    };
    for (selection, only, mixed) in [
        (
            "default",
            json!([AUDIT]),
            json!({"default":[AUDIT], "pick":[APP_A]}),
        ),
        (
            "proposed",
            json!({"pick":[AUDIT]}),
            json!({"default":[APP_A], "pick":[AUDIT]}),
        ),
    ] {
        let mut setup = Setup::new(
            authority,
            json!({"reader":{"http-probe":only}, "archivist":{"http-probe":mixed}}),
        )
        .with_bindings([aws("reports", AUDIT), aws("unlisted", SUPPORT)])
        .with_policy(&format!(r#"{ANY_SECRET} {}
            @id("selection") forbid(principal, action == Dekopon::Action::"secret.use",
                resource == Dekopon::Secret::"{AUDIT}") unless {{ context.selection == "{selection}" }};"#,
            forbid_login("bob", AUDIT)
        ));
        setup.people = vec!["alice", "bob"];
        let broker = setup.build(authority).await.expect("broker");
        for (person, page, told) in [
            (
                "alice",
                Some(format!(
                    "{YOU_HOLD}  {AUDIT}  {:<25}  GET {authority}/reports\n",
                    "--secret to use it"
                )),
                format!("name a login with --secret: {AUDIT}"),
            ),
            ("bob", None, "name a login with --secret".to_owned()),
        ] {
            assert_eq!(
                held(&help(&broker, person, "reader").await),
                page.as_deref()
            );
            let (refused, _) = call_as(
                &broker,
                person,
                "reader",
                FETCH,
                (authority, "/reports"),
                None,
            )
            .await;
            assert_unbound(&refused, &told);
        }
        for (person, path, hint) in [
            ("alice", "/reports", format!("{AUDIT} covers it.")),
            (
                "alice",
                "/reports-old",
                "No login you hold for this command covers it.".to_owned(),
            ),
            (
                "bob",
                "/reports",
                "No login you hold for this command covers it.".to_owned(),
            ),
        ] {
            let (refused, _) = call_as(
                &broker,
                person,
                "archivist",
                FETCH,
                (authority, path),
                Some(bearer(APP_A)),
            )
            .await;
            assert_eq!(refused.result.outcome, Denied);
            assert_eq!(
                message(refused),
                Some(format!("GET {path} is outside {APP_A}. {hint}"))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_aws_pick_is_visible_beside_implicit_and_ambiguous_bearer_picks() {
    let upstream = private_upstream(1, "{}");
    let authority = upstream.authority();
    let broker = Setup::new(
        authority,
        json!({
            "reader": {"http-probe": {"pick":[AUDIT, APP_A]}},
            "archivist": {"http-probe": {"pick":[AUDIT, APP_A, APP_B]}},
        }),
    )
    .with_bindings([
        SecretUseBinding {
            sink: SecretSinkKind::AwsSigV4,
            ..secret_binding("reports", AUDIT, authority, "/reports")
        },
        secret_binding("app-b", APP_B, authority, PATH),
    ])
    .with_policy(ANY_SECRET)
    .build(authority)
    .await
    .expect("broker");
    let page = help(&broker, "caller", "reader").await;
    assert!(
        page.lines()
            .any(|line| line.contains(AUDIT) && line.contains("--secret to use it"))
    );
    let (sent, stdout) = call(&broker, "reader", FETCH, authority, None).await;
    assert_eq!(sent.result.outcome, Succeeded);
    assert_eq!(status(&stdout), 200);
    let (refused, _) = call(&broker, "archivist", FETCH, authority, None).await;
    assert_unbound(
        &refused,
        &format!("name a login with --secret: {APP_A}, {APP_B}, {AUDIT}"),
    );
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn each_person_reads_their_own_logins_and_the_tool_page_is_the_same_for_all() {
    let authority = "127.0.0.1:9";
    let mut setup = Setup::new(
        authority,
        json!({
            "reader": { "http-probe": { "default": [APP_A], "pick": [SUPPORT, AUDIT] } },
            "archivist": { "http-probe": [] },
        }),
    )
    .with_bindings([
        secret_binding("support", SUPPORT, authority, "/v1/tickets"),
        secret_binding("audit", AUDIT, authority, "/v1/audit"),
    ])
    .with_policy(&(permit_login("alice", SUPPORT) + &permit_login("bob", AUDIT)));
    setup.people = vec!["alice", "bob", "carol"];
    let broker = setup.build(authority).await.expect("broker");

    for (person, own) in [
        ("alice", Some((SUPPORT, "/v1/tickets"))),
        ("bob", Some((AUDIT, "/v1/audit"))),
        ("carol", None),
    ] {
        let width = own.map_or(APP_A.len(), |(secret, _)| secret.len());
        let row = |secret: &str, use_it: &str, path: &str| {
            format!("  {secret:<width$}  {use_it:<25}  GET {authority}{path}\n")
        };
        let rows = row(APP_A, "used when you name none", PATH)
            + &own.map_or_else(String::new, |(secret, path)| {
                row(secret, "--secret to use it", path)
            });
        let page = help(&broker, person, "reader").await;
        assert_eq!(held(&page), Some(format!("{YOU_HOLD}{rows}").as_str()));
        assert_eq!(held(&help(&broker, person, "archivist").await), None);
        let tool = broker.command_word_help(&session(person, "reader"));
        assert_eq!(tool, broker.command_word_help(&session("alice", "reader")));
        assert_eq!(tool["httpprobe"].lines().last(), Some(LISTS_LOGINS));
        assert!(
            !tool["httpprobe"].contains("drn:secret:tracker"),
            "{tool:?}"
        );
        let bare = broker.command_word_help(&session(person, "archivist"));
        assert!(!bare["httpprobe"].contains(LISTS_LOGINS), "{bare:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_login_is_one_entry_that_merges_methods_and_stops_after_three_paths() {
    let authority = "127.0.0.1:9";
    let path = |path: &str| HttpPathRule::Exact {
        path: path.to_owned(),
    };
    let on = |id: &str, capability: &str, binding| SecretUseBinding {
        binding_id: id.to_owned(),
        capabilities: [capability.parse().expect("capability")].into(),
        ..binding
    };
    let audit = |paths: &[&str]| SecretUseBinding {
        allowed_paths: paths.iter().copied().map(path).collect(),
        ..secret_binding("audit", AUDIT, authority, PATH)
    };
    let mut setup = Setup::new(
        authority,
        json!({ "reader": { "http-probe": { "default": [SUPPORT], "pick": [AUDIT, SITE] } } }),
    )
    .with_policy(ANY_SECRET);
    setup.bindings = vec![
        on("read", FETCH, secret_binding("", SUPPORT, authority, "/")),
        on(
            "write",
            PURGE,
            SecretUseBinding {
                allowed_methods: vec!["DELETE".to_owned()],
                ..secret_binding("", SUPPORT, authority, "/")
            },
        ),
        on("audit", FETCH, audit(&["/a", "/b", "/c", "/d", "/e"])),
        on(
            "site",
            FETCH,
            SecretUseBinding {
                sink: SecretSinkKind::VmPrecondition,
                ..secret_binding("", SITE, authority, PATH)
            },
        ),
    ];
    let broker = setup.build(authority).await.expect("broker");
    let access = broker.credential_access();
    let row = access
        .credentials
        .iter()
        .find(|row| row.secret == drn(SUPPORT))
        .expect("support login");
    let methods = |id| {
        &row.capabilities
            .iter()
            .find(|bound| bound.capability.as_str() == id)
            .expect("binding for this capability")
            .methods
    };
    assert_eq!(methods(FETCH), &["GET"]);
    assert_eq!(methods(PURGE), &["DELETE"]);
    assert!(
        row.to_string()
            .contains(&format!("capability\t{PURGE}\tDELETE\t"))
    );

    let page = help(&broker, "caller", "reader").await;

    assert_eq!(
        held(&page),
        Some(
            format!(
                "{YOU_HOLD}  {SUPPORT}  used when you name none    DELETE,GET {authority}/\n  \
                 {AUDIT}    --secret to use it         GET {authority}/a, GET {authority}/b, \
                 GET {authority}/c and 2 more\n  \
                 {SITE}     put in a VM when it starts\n"
            )
            .as_str()
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_of_eight_people_spends_the_one_pick_open_to_them_without_naming_it() {
    const PEOPLE: [&str; 8] = ["p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8"];
    let upstream = private_upstream(PEOPLE.len(), r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let own = |person: &str| format!("drn:secret:tracker/{person}");
    let picks = PEOPLE.map(own);
    let mut setup = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "pick": picks } } }),
    )
    .with_bindings(PEOPLE.map(|person| secret_binding(person, &own(person), &authority, PATH)))
    .with_policy(
        &(PEOPLE
            .map(|person| permit_login(person, &own(person)))
            .concat()
            + &permit_login("two", &own("p1"))
            + &permit_login("two", &own("p2"))),
    );
    setup.people = [&PEOPLE[..], &["two", "none"]].concat();
    let broker = setup.build(&authority).await.expect("broker");
    let (audit, _guard) = audit_capture();

    for person in PEOPLE {
        let (sent, stdout) =
            call_as(&broker, person, "reader", FETCH, (&authority, PATH), None).await;
        assert_eq!(sent.result.outcome, Succeeded, "{person}: {sent:?}");
        assert_eq!(status(&stdout), 200, "{person}");
        assert!(
            held(&help(&broker, person, "reader").await)
                .is_some_and(|page| page.contains(&format!("{}  used when", own(person)))
                    && page.matches("drn:secret:").count() == 1),
            "{person}"
        );
    }
    let spent = audit_records(&audit, ("decision.id", "allow-invoke-reader"))
        .iter()
        .filter(|record| record.field("audit.event") == Some("broker.decision"))
        .map(|record| record.field("secret").map(str::to_owned))
        .collect::<Vec<_>>();
    assert_eq!(spent, PEOPLE.map(|person| Some(own(person))));
    assert!(audit.spans_text().contains("proposed"), "sent as a pick");

    for (person, told) in [
        (
            "two",
            "name a login with --secret: drn:secret:tracker/p1, drn:secret:tracker/p2",
        ),
        ("none", "name a login with --secret"),
    ] {
        let (refused, _) =
            call_as(&broker, person, "reader", FETCH, (&authority, PATH), None).await;
        assert_unbound(&refused, told);
    }
    let heard = upstream.recorded();
    assert_eq!(heard.len(), PEOPLE.len());
    for (person, request) in PEOPLE.iter().zip(heard) {
        let request = String::from_utf8(request).expect("ASCII request");
        let own = format!("authorization: Bearer {}\r\n", token(&own(person)));
        assert!(request.contains(&own), "{person}: {request}");
    }
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_one_open_pick_goes_in_place_of_a_default_closed_to_this_person() {
    for sink in [SecretSinkKind::HttpBearer, SecretSinkKind::Nothing] {
        let upstream = private_upstream(1, r#"{"ok":true}"#);
        let authority = upstream.authority().to_owned();
        let mut setup = Setup::new(
            &authority,
            json!({ "reader": { "http-probe": { "default": [APP_A], "pick": [APP_B, AUDIT] } } }),
        )
        .with_policy(
            &(permit_login("alice", APP_B)
                + &forbid_login("alice", APP_A)
                + &forbid_login("bob", APP_A)
                + &permit_login("bob", APP_B)
                + &permit_login("bob", AUDIT)
                + &forbid_login("carol", APP_A)),
        );
        setup.people = vec!["alice", "bob", "carol"];
        setup.bindings = vec![
            SecretUseBinding {
                sink,
                ..secret_binding("app-a", APP_A, &authority, PATH)
            },
            secret_binding("app-b", APP_B, &authority, PATH),
            secret_binding("audit", AUDIT, &authority, PATH),
        ];
        let broker = setup.build(&authority).await.expect("broker");
        let ask = |person: &'static str, secret_use| {
            call_as(
                &broker,
                person,
                "reader",
                FETCH,
                (&authority, PATH),
                secret_use,
            )
        };

        let (_, sent) = ask("alice", None).await;
        assert_eq!(status(&sent), 200, "{sink}");
        let (named, _) = ask("alice", Some(bearer(APP_A))).await;
        assert_eq!(
            message(named),
            Some(format!(
                "{APP_A} can't be used here. Leave out --secret: this chat has a login for \
                 httpprobe."
            ))
        );
        let (several, _) = ask("bob", None).await;
        assert_unbound(
            &several,
            &format!("name a login with --secret: {APP_B}, {AUDIT}"),
        );
        let (closed, _) = ask("carol", None).await;
        assert_eq!(
            message(closed).as_deref(),
            Some("this login isn't open to the person asking"),
            "{sink}"
        );
        upstream.join();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_refused_for_the_login_it_names_goes_once_the_name_is_left_out() {
    let upstream = private_upstream(2, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let mut setup = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "default": [APP_A], "pick": [APP_B] } } }),
    )
    .with_bindings([secret_binding("app-b", APP_B, &authority, PATH)])
    .with_policy(&(forbid_login("bob", APP_A) + &permit_login("bob", APP_B)));
    setup.people = vec!["alice", "bob"];
    let broker = setup.build(&authority).await.expect("broker");

    for person in ["alice", "bob"] {
        for secret in [SUPPORT, NOWHERE] {
            let (refused, _) = call_as(
                &broker,
                person,
                "reader",
                FETCH,
                (&authority, PATH),
                Some(bearer(secret)),
            )
            .await;
            assert_eq!(
                message(refused),
                Some(format!(
                    "{secret} can't be used here. Leave out --secret: this chat has a login for \
                     httpprobe."
                ))
            );
        }
        let (_, retried) =
            call_as(&broker, person, "reader", FETCH, (&authority, PATH), None).await;
        assert_eq!(status(&retried), 200, "{person}");
    }
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_outside_its_login_is_refused_naming_the_open_login_that_covers_it() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    let elsewhere = "127.0.0.1:10";
    let mut setup = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "default": [SUPPORT], "pick": [AUDIT, APP_B] } } }),
    )
    .with_bindings([
        SecretUseBinding {
            allow_query: true,
            allowed_hosts: vec![authority.clone(), elsewhere.to_owned()],
            ..secret_binding("audit", AUDIT, &authority, "/v1/audit")
        },
        secret_binding("app-b", APP_B, &authority, "/v1/audit"),
    ])
    .with_policy(
        &(permit_login("alice", AUDIT) + &permit_login("two", AUDIT) + &permit_login("two", APP_B)),
    );
    setup.people = vec!["alice", "bob", "two"];
    setup.bindings[0] = secret_binding("support", SUPPORT, &authority, "/v1/tickets");
    let broker = setup
        .build_allowing(&authority, &[&authority, elsewhere])
        .await
        .expect("broker");

    for (person, host, path, named, told) in [
        (
            "alice",
            authority.as_str(),
            "/v1/audit",
            None,
            format!(
                "GET /v1/audit is outside {SUPPORT}, the login used when you name none. {AUDIT} covers it."
            ),
        ),
        (
            "alice",
            &authority,
            "/v1/audit",
            Some(SUPPORT),
            format!("GET /v1/audit is outside {SUPPORT}. {AUDIT} covers it."),
        ),
        (
            "alice",
            &authority,
            "/v1/tickets",
            Some(AUDIT),
            format!("GET /v1/tickets is outside {AUDIT}. {SUPPORT} covers it."),
        ),
        (
            "two",
            &authority,
            "/v1/audit",
            None,
            format!(
                "GET /v1/audit is outside {SUPPORT}, the login used when you name none. {APP_B}, {AUDIT} cover it."
            ),
        ),
        (
            "two",
            &authority,
            "/v1/audit?page=2",
            Some(APP_B),
            format!("GET /v1/audit with a query is outside {APP_B}. {AUDIT} covers it."),
        ),
        (
            "bob",
            &authority,
            "/v1/audit",
            None,
            format!(
                "GET /v1/audit is outside {SUPPORT}, the login used when you name none. No login you hold for this command covers it."
            ),
        ),
        (
            "alice",
            elsewhere,
            "/v1/audit",
            None,
            format!("this command's login isn't set up here for {elsewhere}. {AUDIT} covers it."),
        ),
        (
            "bob",
            elsewhere,
            "/v1/audit",
            None,
            format!("this command's login isn't set up here for {elsewhere}"),
        ),
    ] {
        let (refused, _) = call_as(
            &broker,
            person,
            "reader",
            FETCH,
            (host, path),
            named.map(bearer),
        )
        .await;
        assert_eq!(refused.result.outcome, Denied, "{told}");
        assert_eq!(message(refused), Some(told));
    }
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vm_command_that_names_no_runner_takes_the_one_open_bearer_pick() {
    let authority = "127.0.0.1:9";
    for (picks, told) in [
        (
            json!([LOGIN, RUNNER, AUDIT]),
            "site: login unavailable (retryable=false); site: no shared exec scope with runner bearer (retryable=false)".to_owned(),
        ),
        (
            json!([LOGIN, RUNNER, APP_A]),
            format!(
                "no default login for the runner: name the runner's secret with --secret: \
                 {APP_A}, {RUNNER}"
            ),
        ),
    ] {
        let broker = Setup::new(
            authority,
            json!({ "reader": { "http-probe": { "pick": picks } } }),
        )
        .with_policy(ANY_SECRET)
        .with_bindings([SecretUseBinding {
            sink: SecretSinkKind::HttpBasic,
            basic_username: Some("user-a".to_owned()),
            ..secret_binding("audit", AUDIT, authority, PATH)
        }])
        .with_persona(authority)
        .build(authority)
        .await
        .expect("broker");

        let proposal = Some(vm_proposal_on_default());
        let (refused, _) = call(&broker, "reader", FETCH, authority, proposal).await;
        assert_eq!(message(refused), Some(told));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vm_command_naming_a_runner_it_cannot_use_hears_when_to_leave_it_out() {
    let authority = "127.0.0.1:9";
    for (list, advice) in [
        (
            json!({ "default": [RUNNER], "pick": [LOGIN] }),
            ". Leave out --secret: this chat has a login for httpprobe",
        ),
        (json!({ "pick": [LOGIN] }), ""),
    ] {
        let broker = Setup::new(authority, json!({ "reader": { "http-probe": list } }))
            .with_policy(ANY_SECRET)
            .with_persona(authority)
            .build(authority)
            .await
            .expect("broker");
        for runner in [APP_B, NOWHERE] {
            let proposal = Some(vm_proposal(runner));
            let (refused, _) = call(&broker, "reader", FETCH, authority, proposal).await;
            assert_eq!(
                message(refused),
                Some(format!(
                    "runner bearer: {runner} can't be used here{advice} (retryable=false)"
                ))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_outside_a_sink_none_default_is_told_of_the_open_login_that_covers_it() {
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    let mut setup = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "default": [NOWHERE], "pick": [AUDIT] } } }),
    )
    .with_policy(&permit_login("alice", AUDIT));
    setup.people = vec!["alice", "bob"];
    setup.bindings = vec![SecretUseBinding {
        sink: SecretSinkKind::Nothing,
        capabilities: [FETCH, PURGE]
            .map(|capability| capability.parse().expect("capability"))
            .into(),
        ..secret_binding("public", NOWHERE, &authority, "/public")
    }];
    setup.bindings.extend(
        [(FETCH, "GET"), (PURGE, "DELETE")].map(|(capability, method)| SecretUseBinding {
            capabilities: [capability.parse().expect("capability")].into(),
            allowed_methods: vec![method.to_owned()],
            allowed_paths: vec![HttpPathRule::SegmentPrefix {
                path: "/".to_owned(),
            }],
            allow_query: true,
            ..secret_binding(capability, AUDIT, &authority, "/")
        }),
    );
    let broker = setup.build(&authority).await.expect("broker");

    for (capability, path, asked) in [
        (FETCH, "/audit", "GET /audit"),
        (FETCH, "/public?page=2", "GET /public with a query"),
        (PURGE, "/public", "DELETE /public"),
    ] {
        for (person, way_on) in [
            ("alice", format!("{AUDIT} covers it.")),
            (
                "bob",
                "No login you hold for this command covers it.".to_owned(),
            ),
        ] {
            let to = (authority.as_str(), path);
            let (refused, _) = call_as(&broker, person, "reader", capability, to, None).await;
            assert_eq!(refused.result.outcome, Denied, "{asked}");
            assert_eq!(
                message(refused),
                Some(format!(
                    "{asked} is outside what this command may send without a login. {way_on}"
                ))
            );
        }
    }
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_covered_by_a_login_family_shows_where_to_name_the_role() {
    const FAMILY: &str = "drn:secret:shop/login/*";
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority();
    let broker = Setup::new(
        authority,
        json!({
            "reader": {"http-probe": {"default": [NOWHERE], "pick": [FAMILY]}},
            "archivist": {"http-probe": {"default": [NOWHERE], "pick": [FAMILY, AUDIT]}},
        }),
    )
    .with_policy(ANY_SECRET)
    .with_bindings([
        SecretUseBinding {
            sink: SecretSinkKind::Nothing,
            ..secret_binding("public", NOWHERE, authority, "/public")
        },
        SecretUseBinding {
            secret: SecretDrn::parse_entry(FAMILY.to_owned()).expect("login family"),
            ..secret_binding("shop", LOGIN, authority, "/items")
        },
        secret_binding("audit", AUDIT, authority, "/items"),
    ])
    .build(authority)
    .await
    .expect("broker");

    for (agent, hint) in [
        ("reader", "drn:secret:shop/login/ROLE covers it.".to_owned()),
        (
            "archivist",
            format!("drn:secret:shop/login/ROLE, {AUDIT} cover it."),
        ),
    ] {
        let (refused, _) =
            call_as(&broker, "caller", agent, FETCH, (authority, "/items"), None).await;
        assert_eq!(refused.result.outcome, Denied);
        assert_eq!(
            message(refused),
            Some(format!(
                "GET /items is outside what this command may send without a login. {hint}"
            ))
        );
    }
    assert!(upstream.recorded().is_empty(), "nothing left the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sink_none_default_sends_no_login_by_name_and_is_refused_like_an_unknown_one_when_closed()
{
    let upstream = private_upstream(1, r#"{"ok":true}"#);
    let authority = upstream.authority().to_owned();
    let nothing = "drn:secret:example/no-login";
    let mut setup = Setup::new(
        &authority,
        json!({ "reader": { "http-probe": { "default": [nothing], "pick": [APP_A] } } }),
    )
    .with_policy(
        &(permit_login("alice", APP_A)
            + &permit_login("bob", APP_A)
            + &forbid_login("bob", nothing)),
    )
    .with_bindings([SecretUseBinding {
        sink: SecretSinkKind::Nothing,
        ..secret_binding("no-login", nothing, &authority, PATH)
    }]);
    setup.people = vec!["alice", "bob"];
    let broker = setup.build(&authority).await.expect("broker");
    let to = (authority.as_str(), PATH);

    let named = Some(bearer(nothing));
    let (_, sent) = call_as(&broker, "alice", "reader", FETCH, to, named).await;
    assert_eq!(status(&sent), 401, "alice's open pick is not sent");

    for (person, proposal, told) in [
        (
            "bob",
            bearer(nothing),
            format!(
                "{nothing} can't be used here. Leave out --secret: this chat has a login for httpprobe."
            ),
        ),
        (
            "bob",
            bearer(NOWHERE),
            format!(
                "{NOWHERE} can't be used here. Leave out --secret: this chat has a login for httpprobe."
            ),
        ),
        (
            "alice",
            vm_proposal(nothing),
            format!("runner bearer: {nothing} can't be used here (retryable=false)"),
        ),
    ] {
        let (refused, _) = call_as(&broker, person, "reader", FETCH, to, Some(proposal)).await;
        assert_eq!(refused.result.outcome, Denied);
        assert!(
            message(refused).is_some_and(|said| said.starts_with(&told)),
            "{told}"
        );
    }
    assert!(!upstream.request_text().contains("authorization:"));
    upstream.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn leaving_the_name_out_is_advised_only_for_the_hosts_a_login_is_open_on() {
    let (authority, other) = ("127.0.0.1:9", "127.0.0.1:10");
    let mut setup = Setup::new(
        authority,
        json!({ "reader": { "http-probe": { "default": [APP_A, APP_B] } } }),
    )
    .with_bindings([secret_binding("app-b", APP_B, other, PATH)])
    .with_policy(
        &(forbid_login("one", APP_B) + &forbid_login("none", APP_A) + &forbid_login("none", APP_B)),
    );
    setup.people = vec!["both", "one", "none"];
    let broker = setup
        .build_allowing(authority, &[authority, other])
        .await
        .expect("broker");

    for (person, advice) in [
        (
            "both",
            " Leave out --secret: this chat has a login for httpprobe.",
        ),
        (
            "one",
            " Leave out --secret: this chat has a login for httpprobe on 127.0.0.1:9.",
        ),
        ("none", ""),
    ] {
        let named = Some(bearer(NOWHERE));
        let to = (other, PATH);
        let (refused, _) = call_as(&broker, person, "reader", FETCH, to, named).await;
        assert_eq!(
            message(refused),
            Some(format!("{NOWHERE} can't be used here.{advice}"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_help_request_a_provider_reads_as_work_starts_none() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-raw-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("HTTP fixture loads");
    let provider = registry
        .capabilities()
        .find(|(_, capability)| capability.id.as_str() == FETCH)
        .map(|(provider, _)| provider.to_string())
        .expect("the component declares the fetch");
    let word = registry.command_words()[0].clone();
    let mut setup = Setup::new("127.0.0.1:9", json!({}));
    setup.bindings = Vec::new();
    let constraints = dekopon_capability::ExecutionConstraints::default();
    let broker = setup
        .over(registry, [(FETCH, set(&provider, constraints))])
        .expect("broker");
    let run = async |argv: &[&str]| {
        let argv = argv.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
        let context = session("caller", "reader");
        broker
            .run_command(&context, None, None, &word, &argv, false)
            .await
            .expect("the word runs")
    };

    assert!(matches!(run(&[]).await, CommandRunOutcome::Proposed { .. }));
    assert_eq!(
        run(&["--help"]).await,
        CommandRunOutcome::Rendered {
            stdout: String::new(),
            stderr: format!("{word}: help is unavailable\n"),
            status: 2,
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_check_never_counts_a_vm_login_as_one_a_call_could_go_with() {
    let authority = "127.0.0.1:9";
    let mut setup = Setup::new(
        authority,
        json!({ "reader": { "http-probe": { "pick": [LOGIN] } } }),
    )
    .with_persona(authority);
    setup
        .bindings
        .retain(|binding| binding.secret == drn(LOGIN));
    let access = setup
        .build(authority)
        .await
        .expect("broker")
        .credential_access();
    assert_eq!(
        access.warnings,
        [CredentialWarning::Refused {
            agent: "reader".parse().expect("agent"),
            provider: "http-probe".parse().expect("provider"),
            capabilities: [FETCH, PURGE]
                .map(|capability| capability.parse().expect("capability"))
                .to_vec(),
            gap: LoginGap::EveryHost,
        }]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_about_a_send_counts_the_lone_pick_the_send_would_spend() {
    let authority = "127.0.0.1:9";
    let mut setup = Setup::new(
        authority,
        json!({ "reader": { "http-probe": { "pick": [APP_A, AUDIT] } } }),
    )
    .with_bindings([secret_binding("audit", AUDIT, authority, PATH)])
    .with_policy(
        &(permit_login("alice", AUDIT) + &permit_login("two", APP_A) + &permit_login("two", AUDIT)),
    );
    setup.people = vec!["alice", "two", "none"];
    let broker = setup.build(authority).await.expect("broker");
    let invocation: InvocationId = "asking".parse().expect("invocation");

    for (person, passes) in [("alice", true), ("two", false), ("none", false)] {
        let claim = Attestation::for_subject(
            AttestedSubject::one(caller_subject(person)).expect("one-form subject"),
            "reader".parse().expect("agent"),
        )
        .bound_to(invocation.clone());
        let question = SendQuestion {
            provider: "http-probe".parse().expect("provider"),
            capability: FETCH.parse().expect("capability"),
            requests: vec![AskedRequest {
                method: "GET".to_owned(),
                url: format!("http://{authority}{PATH}"),
                headers: BTreeMap::new(),
                body: String::new(),
            }],
        };
        let answered = broker.would_pass(
            &service_context("gateway"),
            Some(&AttestorGrant { namespaces: None }),
            &claim,
            &invocation,
            question,
        );
        assert_eq!(answered, Ok(vec![passes]), "{person}");
    }
}
