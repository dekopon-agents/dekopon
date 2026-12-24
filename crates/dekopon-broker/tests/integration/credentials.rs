#![allow(clippy::disallowed_methods)]

use std::{collections::BTreeSet, sync::Arc};

use dekopon_broker::{
    AssetInvocationResult, Broker, BrokerBuildError, BrokerLimits, ConstraintSet,
    CredentialProblem, CredentialRole, CredentialWarning, LoginGap, PolicyEngine, PolicyWorld,
    SecretCatalog, SecretUseBinding,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry};
use dekopon_capability::{
    EffectKind,
    InvocationOutcome::{Denied, Succeeded},
};
use dekopon_core::{CapabilityId, RiskLevel, SecretDrn, SecretSinkKind, SecretUseProposal};
use dekopon_test_support::{LoopbackServer, provider_fixture};
use serde_json::{Value, json};

use super::{
    audit_capture, audit_records,
    broker::{
        StaticSecretResolver, callers, catalog, credentials, direct_peer, invoke_printing,
        loopback_constraints, principal, request, secret_binding, service_context, set,
        set_with_metadata,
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
    credentials: Value,
    secret_policy: String,
    bindings: Vec<SecretUseBinding>,
    profile: Option<SecretDrn>,
    subscriptions: BTreeSet<SecretDrn>,
}

impl Setup {
    fn new(authority: &str, credentials: Value) -> Self {
        Self {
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
            [
                (FETCH, fetch),
                (
                    PURGE,
                    set_with_metadata(
                        "http-probe",
                        EffectKind::ExternalWrite,
                        RiskLevel::High,
                        purge,
                    ),
                ),
            ],
        )
    }

    fn over<const N: usize>(
        self,
        registry: BrokerProviderRegistry,
        sets: [(&str, ConstraintSet); N],
    ) -> Result<Broker, BrokerBuildError> {
        let world = PolicyWorld::new(
            [principal("caller")],
            sets.iter().map(|(capability, set)| {
                (
                    capability.parse().expect("capability"),
                    set.provider.clone(),
                )
            }),
        )
        .expect("world")
        .with_secrets([APP_A, APP_B, LOGIN, RUNNER].map(drn));
        let policies = format!(
            r#"@id("prompt") permit(principal == Dekopon::Principal::"caller",
                action == Dekopon::Action::"agent.prompt", resource)
                when {{ context.via == "gateway" }};
            @id("capabilities") permit(principal == Dekopon::Principal::"caller",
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
            callers(["caller"]),
            BrokerLimits::default(),
        )?
        .with_secret_catalog(
            SecretCatalog::new(
                self.bindings,
                Arc::new(StaticSecretResolver(TOKEN.as_bytes())),
            )?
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
    let mut invocation = request(
        &format!("invoke-{agent}"),
        capability,
        json!({ "uri": format!("http://{authority}{PATH}") }),
    );
    invocation.secret_use = secret_use;
    invoke_printing(broker, "caller", agent, invocation)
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
    let (effect, risk) = registry
        .capabilities()
        .find(|(_, capability)| capability.id.as_str() == READ)
        .map(|(_, capability)| (capability.effect, capability.risk))
        .expect("the released component declares the read");
    let mut setup = Setup::new(&authority, json!({ "archivist": { "gh": [APP_A] } }));
    setup.bindings = vec![SecretUseBinding {
        capabilities: [READ.parse().expect("capability")].into(),
        ..secret_binding("app-a", APP_A, &authority, "/users/octocat")
    }];
    let broker = setup
        .over(
            registry,
            [(
                READ,
                set_with_metadata("gh", effect, risk, loopback_constraints(&authority)),
            )],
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
        refusal["invocation"] = json!(null);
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
async fn a_pick_is_spent_only_when_the_call_names_it() {
    let upstream = private_upstream(1, r#"{"ok":true}"#);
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

    let (unnamed, _) = call(&broker, "archivist", FETCH, &authority, None).await;
    assert_unbound(&unnamed, "name a login with --secret");
    let (_, named) = call(&broker, "archivist", FETCH, &authority, Some(bearer(APP_A))).await;
    assert_eq!(status(&named), 200);
    for secret in [APP_A, APP_B, NOWHERE] {
        let (refused, _) = call(&broker, "reader", FETCH, &authority, Some(bearer(secret))).await;
        assert_secret_denied(&refused, secret);
    }
    assert_eq!(upstream.recorded().len(), 1);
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
async fn a_person_naming_a_login_not_open_to_them_reads_so_and_the_log_names_the_login() {
    const CLOSED: &str = "this login isn't open to the person asking";
    let upstream = LoopbackServer::stalled();
    let authority = upstream.authority().to_owned();
    for (list, told) in [
        (json!({ "pick": [APP_B] }), CLOSED.to_owned()),
        (
            json!({ "default": [APP_A], "pick": [APP_B] }),
            format!("{CLOSED}; this command has a default login: leave out `--secret` to use it"),
        ),
        (
            json!({ "default": [LOGIN], "pick": [APP_B] }),
            format!("{CLOSED}; this command has a default login: leave out `--secret` to use it"),
        ),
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

        let (refused, _) = call(&broker, "reader", FETCH, &authority, Some(bearer(APP_B))).await;

        assert_secret_denied(&refused, &told);
        assert_eq!(
            refused.result.detail.map(|detail| detail.message),
            Some(told)
        );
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
        ("an unnamed default", None, &["default"][..]),
        ("a named default", Some(bearer(APP_A)), &["default"]),
        ("a pick", Some(bearer(APP_B)), &["proposed"]),
        (
            "a persona and its runner",
            Some(vm_proposal(APP_A)),
            &["proposed", "default"],
        ),
        (
            "a persona on the default runner",
            Some(vm_proposal_on_default()),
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
            "only picks",
            json!({ "pick": [LOGIN, RUNNER] }),
            app_b(SecretSinkKind::HttpBearer, &authority),
            Some("drn:secret:example/login,drn:secret:example/runner"),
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
    for (pick, reason) in [
        (
            json!([LOGIN]),
            "this login isn't open to the person asking (retryable=false)",
        ),
        (json!([]), "secret-denied (retryable=false)"),
    ] {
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
                refused.result.detail.map(|detail| detail.message),
                Some(format!("site: {reason}")),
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
