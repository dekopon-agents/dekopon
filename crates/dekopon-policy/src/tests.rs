use dekopon_capability::EffectKind;
use dekopon_core::{RiskLevel, SecretSinkKind};
use serde_json::json;

use super::{
    AGENT_PROMPT_ACTION, DEFAULT_SECRET_USE_POLICY_ID, HttpRequestFacts, MAX_POLICY_BYTES,
    OpaqueBody, PolicyBuildError, PolicyContext, PolicyDecision, PolicyEngine, PolicyRequest,
    PolicyTarget, PolicyWorld, RequestBody, SECRET_USE_ACTION, SecretSelection, UnresolvedKind,
};

fn world() -> PolicyWorld {
    PolicyWorld::new(
        ["cpetersen", "direct-caller"].map(|name| name.parse().expect("valid principal fixture")),
        ["cli-probe.upper", "cli-probe.reverse"].map(|name| {
            (
                name.parse().expect("valid capability fixture"),
                "cli-probe".parse().expect("valid provider fixture"),
            )
        }),
    )
    .expect("distinct fixtures build a world")
}

fn world_with_secret() -> PolicyWorld {
    world().with_secrets(["drn:secret:api/token"
        .parse()
        .expect("canonical secret DRN")])
}

fn capability_request(principal: &str, capability: &str, context: PolicyContext) -> PolicyRequest {
    PolicyRequest {
        principal: principal.parse().expect("valid principal fixture"),
        target: PolicyTarget::Capability {
            capability: capability.parse().expect("valid capability fixture"),
            provider: "cli-probe".parse().expect("valid provider fixture"),
            effect: EffectKind::ReadOnly,
            risk: RiskLevel::Low,
        },
        context,
    }
}

fn prompt_request(principal: &str, agent: &str, context: PolicyContext) -> PolicyRequest {
    PolicyRequest {
        principal: principal.parse().expect("valid principal fixture"),
        target: PolicyTarget::AgentPrompt {
            agent: agent.parse().expect("valid agent fixture"),
        },
        context,
    }
}

fn secret_request(principal: &str, context: PolicyContext) -> PolicyRequest {
    selected_secret_request(principal, SecretSelection::Proposed, context)
}

fn selected_secret_request(
    principal: &str,
    selection: SecretSelection,
    context: PolicyContext,
) -> PolicyRequest {
    PolicyRequest {
        principal: principal.parse().expect("valid principal fixture"),
        target: PolicyTarget::SecretUse {
            secret: "drn:secret:api/token"
                .parse()
                .expect("canonical secret DRN"),
            capability: "cli-probe.upper".parse().expect("capability"),
            provider: "cli-probe".parse().expect("provider"),
            sink: SecretSinkKind::HttpBearer,
            selection,
        },
        context,
    }
}

fn via(name: &str) -> PolicyContext {
    PolicyContext {
        via: Some(name.to_owned()),
        agent: Some("reviewer".to_owned()),
        ..PolicyContext::default()
    }
}

fn session() -> PolicyContext {
    via("dekopon-gatewayd")
}

fn facts(body: Option<&[u8]>) -> HttpRequestFacts {
    HttpRequestFacts {
        method: "POST".into(),
        host: "example.com".into(),
        path: "/api/send".into(),
        query: String::new(),
        headers: vec![],
        body: RequestBody::Buffered(body.map(<[u8]>::to_vec).unwrap_or_default()),
        content_type: Some("application/json; charset=utf-8".into()),
    }
}

pub(super) fn assert_action_decisions(engine: &PolicyEngine, world: &PolicyWorld) {
    use super::entity_uid;
    use cedar_policy::{Context, Request};

    let types = &engine.entity_types;
    let context = Context::from_json_value(
        json!({
            "via": "dekopon-gatewayd", "agent": "reviewer", "selection": "default",
            "effect": EffectKind::ReadOnly.to_string(), "risk": RiskLevel::Low.to_string(),
            "sink": SecretSinkKind::HttpBearer.to_string(),
            "provider": "cli-probe", "capability": "cli-probe.upper"
        }),
        None,
    )
    .unwrap();
    let http = context
        .clone()
        .merge(facts(Some(b"opaque")).context().unwrap().0)
        .unwrap();
    for action in engine.schema.actions() {
        let name = action.id().unescaped();
        let resource = match name {
            AGENT_PROMPT_ACTION => entity_uid(&types.agent, "reviewer"),
            SECRET_USE_ACTION => entity_uid(&types.secret, "drn:secret:api/token"),
            _ => match world.capabilities().find(|(id, _)| id.as_str() == name) {
                Some((id, _)) if world.memory_capabilities.contains(id) => {
                    entity_uid(&types.memory, "house")
                }
                Some((_, provider)) => entity_uid(&types.provider, provider.as_str()),
                None => entity_uid(&types.provider, "cli-probe"),
            },
        };
        for principal in world.principals() {
            for facts in [&context, &http] {
                let request = Request::new(
                    entity_uid(&types.principal, principal.as_str()),
                    action.clone(),
                    resource.clone(),
                    facts.clone(),
                    None,
                )
                .unwrap();
                let decide = |policies| {
                    engine
                        .authorizer
                        .is_authorized(&request, policies, &engine.entities)
                };
                assert_eq!(
                    decide(engine.actions.for_action(name)),
                    decide(&engine.policies),
                    "{principal} {name}"
                );
            }
        }
    }
}

#[test]
fn example_policies_match_full_cedar_for_every_action() {
    let capabilities = [
        "http-probe.fetch",
        "http-probe.conditional-write",
        "gateway-actions.progress",
        "gateway-control.agent.logs",
        "gateway-control.agent.message",
        "mail.list",
        "mail.read",
        "mail.who",
        "mail.send",
        "mail.send-across",
        "dekopon-provider-follow.stay",
        "dekopon-provider-follow.leave",
        "vm.exec",
    ];
    let world = PolicyWorld::new(
        ["alice".parse().unwrap()],
        capabilities.map(|name| {
            (
                name.parse().unwrap(),
                name.split_once('.').unwrap().0.parse().unwrap(),
            )
        }),
    )
    .unwrap()
    .with_read_only(["http-probe.fetch".parse().unwrap()])
    .with_secrets(
        [
            "drn:secret:control/assertion",
            "drn:secret:slack/archive",
            "drn:secret:anthropic/claude",
        ]
        .map(|name| name.parse().unwrap()),
    );
    for text in [
        include_str!("../../../examples/conditional-write/policies.cedar"),
        include_str!("../../../examples/providers/gateway-actions/progress.cedar"),
        include_str!("../../../examples/providers/gateway-control/logs.cedar"),
        include_str!("../../../examples/providers/gateway-control/mail.cedar"),
        include_str!("../../../examples/providers/gateway-control/message.cedar"),
        include_str!("../../../examples/slack/follow.cedar"),
        include_str!("../../../examples/thread-reader/policies.cedar"),
        include_str!("../../../examples/vm-login/policies.cedar"),
    ] {
        PolicyEngine::new(text, &world).unwrap();
    }
}

#[test]
fn only_matching_scopes_reach_cedar_including_overlaps_and_broker_policies() {
    let (engine, _) = PolicyEngine::build(
        r#"@id("unscoped") forbid(principal, action, resource is Dekopon::Agent);
           @id("body") forbid(principal,
               action in [Dekopon::Action::"cli-probe:read-only", Dekopon::Action::"cli-probe.upper"],
               resource) when { context has request } unless { context.request.body has model };"#,
        r#"@id("dekopon-broker-tools")
           permit(principal, action in Dekopon::Action::"cli-probe:*", resource);"#,
        &grouped_world(),
        super::Handling::Refuse,
    ).unwrap();
    let ids = |action| {
        engine
            .actions
            .for_action(action)
            .policies()
            .map(|p| p.id().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ids("cli-probe.upper"),
        ["unscoped", "body", "dekopon-broker-tools"]
    );
    assert_eq!(
        ids("cli-probe.reverse"),
        ["unscoped", "dekopon-broker-tools"]
    );
    assert_eq!(
        ids(SECRET_USE_ACTION),
        ["unscoped", DEFAULT_SECRET_USE_POLICY_ID]
    );
    assert_eq!(ids(AGENT_PROMPT_ACTION), ["unscoped"]);
    let prompt = engine.authorize(prompt_request("direct-caller", "reviewer", session()));
    assert_eq!(prompt.determining_policy_ids, ["unscoped"]);
    let decision = engine.authorize_http(
        capability_request("direct-caller", "cli-probe.upper", session()),
        facts(Some(b"opaque")),
    );
    assert!(!decision.allowed);
    assert_eq!(decision.determining_policy_ids, ["dekopon-broker-tools"]);
    assert_eq!(decision.erroring_policy_ids, ["body"]);
}

fn header_decision(facts: HttpRequestFacts, unless: &str) -> PolicyDecision {
    let policy = format!(
        r#"
        @id("allow") permit(principal, action, resource);
        @id("header-fence") forbid(principal, action, resource)
        when {{ context has request }}
        unless {{ {unless} }};
    "#
    );
    PolicyEngine::new(&policy, &world())
        .expect("valid guarded header policy")
        .authorize_http(
            capability_request("cpetersen", "cli-probe.upper", session()),
            facts,
        )
}

fn request_json(facts: HttpRequestFacts) -> serde_json::Value {
    facts
        .context()
        .expect("valid request facts")
        .0
        .to_json_value()
        .expect("representable request context")["request"]
        .clone()
}

fn opacity(facts: HttpRequestFacts) -> Option<OpaqueBody> {
    let (context, opaque) = facts.context().expect("valid request facts");
    let body = context
        .to_json_value()
        .expect("representable request context")["request"]
        .get("body")
        .cloned();
    assert_eq!(
        opaque.is_some(),
        body.as_ref() == Some(&json!("opaque")),
        "{body:?}"
    );
    opaque
}

const DECIDE_BODY: &str = r#"{"model":"typesafe/jev-1.13","questions":{"decision":{"type":"choice","instructions":"Choose the best matching label for the supplied evidence.","criteria":{"original":"original","summary":"summary"}}},"state":{"records":[{"ageMs":17,"bytes":512,"exitStatus":null,"outcome":"none","pinned":false,"tool":"none"}]}}"#;
const CHAT_BODY: &str = r#"{"model":"typesafe/jev-1.13","messages":[{"role":"system","content":"label it"},{"role":"user","content":"evidence"}],"temperature":0.7,"logprobs":true,"top_logprobs":5,"response_format":{"type":"json_object"}}"#;
const CANVAS_BODY: &str = r#"{"canvas_id":"F0C907QUHU7","changes":[{"operation":"replace","section_id":"temp:C:abc","document_content":{"type":"markdown","markdown":"new"}}]}"#;

#[test]
fn request_url_method_and_guest_headers_are_exact_or_absent() {
    let mut input = facts(None);
    let request = request_json(input.clone());
    assert_eq!(request["method"], "POST");
    assert_eq!(
        request["url"],
        json!({"host":"example.com","path":"/api/send"})
    );
    input.method = "PATCH".into();
    input.query = "a=1".into();
    assert_eq!(request_json(input.clone())["method"], "PATCH");
    assert_eq!(request_json(input.clone())["url"]["query"], "a=1");

    input.headers = vec![("X-Guest".into(), b"caf\xc3\xa9".to_vec())];
    let decision = header_decision(
        input.clone(),
        "context.request.headers[\"x-guest\"] == \"café\"",
    );
    assert!(decision.allowed && !decision.errors_present);
    input.headers.push(("x-GUEST".into(), b"other".to_vec()));
    let decision = header_decision(input.clone(), "context.request has headers");
    assert!(!decision.allowed && !decision.errors_present);
    input.headers = vec![
        ("Good".into(), b"yes".to_vec()),
        ("Other".into(), vec![0xff]),
    ];
    let decision = header_decision(input.clone(), "context.request has headers");
    assert!(!decision.allowed && !decision.errors_present);

    for name in ["__entity", "__extn", "__expr"] {
        input.headers = vec![(name.into(), b"x".to_vec())];
        let condition = format!("context.request.headers[\"{name}\"] == \"x\"");
        let decision = header_decision(input.clone(), &condition);
        assert!(
            decision.allowed && !decision.errors_present,
            "{name}: {decision:?}"
        );
    }
}

#[test]
fn an_unread_expr_header_does_not_refuse_an_otherwise_permitted_request() {
    let engine = PolicyEngine::new(
        r#"@id("allow") permit(principal, action, resource);"#,
        &world(),
    )
    .expect("ordinary permit");
    let mut input = facts(None);
    input.headers = vec![("__expr".into(), b"x".to_vec())];
    let decision = engine.authorize_http(
        capability_request("cpetersen", "cli-probe.upper", session()),
        input,
    );
    assert!(decision.allowed && !decision.errors_present, "{decision:?}");
}

#[test]
fn representable_json_records_enter_request_context_and_any_other_body_is_opaque() {
    let body = br#"{"channel":"C0123","nested":{"ok":true,"count":-5,"values":["a",2]}}"#;
    let mut input = facts(Some(body));
    let exposed = request_json(input.clone());
    assert_eq!(exposed["body"]["channel"], "C0123");
    assert_eq!(exposed["body"]["nested"]["ok"], true);
    assert_eq!(exposed["body"]["nested"]["count"], -5);
    let set = exposed["body"]["nested"]["values"].as_array().unwrap();
    assert_eq!(set.len(), 2);
    assert!(set.contains(&json!("a")) && set.contains(&json!(2)));

    input.body = RequestBody::Buffered(DECIDE_BODY.as_bytes().to_vec());
    let decide = request_json(input.clone());
    assert_eq!(decide["body"]["model"], "typesafe/jev-1.13");
    let record = &decide["body"]["state"]["records"][0];
    assert_eq!(record["tool"], "none");
    assert!(record.get("exitStatus").is_none(), "{record}");
    input.body = RequestBody::Buffered(CHAT_BODY.as_bytes().to_vec());
    let chat = request_json(input.clone());
    assert_eq!(
        chat["body"]["temperature"],
        json!({"__extn": {"fn": "decimal", "arg": "0.7"}})
    );
    assert_eq!(chat["body"]["top_logprobs"], 5);
    assert_eq!(chat["body"]["response_format"]["type"], "json_object");
    input.body = RequestBody::Buffered(CANVAS_BODY.as_bytes().to_vec());
    assert_eq!(
        request_json(input.clone())["body"]["canvas_id"],
        "F0C907QUHU7"
    );
    input.body = RequestBody::Buffered(br#"{"whole":2.0}"#.to_vec());
    assert_eq!(
        request_json(input.clone())["body"]["whole"],
        json!({"__extn": {"fn": "decimal", "arg": "2.0"}})
    );

    input.body = RequestBody::Buffered(Vec::new());
    assert_eq!(opacity(input.clone()), None);
    assert!(request_json(input.clone()).get("body").is_none());
    input.body = RequestBody::Streamed;
    assert_eq!(opacity(input.clone()), Some(OpaqueBody::Streamed));
    input.body =
        RequestBody::Buffered(format!("{{\"x\":\"{}\"}}", "a".repeat(17 * 1024)).into_bytes());
    assert_eq!(opacity(input.clone()), Some(OpaqueBody::TooLarge));
    for (bad, kind) in [
        ("oops", OpaqueBody::Malformed),
        ("{\"x\":", OpaqueBody::Malformed),
        ("[]", OpaqueBody::Unrepresentable),
        ("null", OpaqueBody::Unrepresentable),
        ("\"x\"", OpaqueBody::Unrepresentable),
        ("{\"x\":[1,null]}", OpaqueBody::Unrepresentable),
        ("{\"x\":0.12345}", OpaqueBody::Unrepresentable),
        ("{\"x\":1e300}", OpaqueBody::Unrepresentable),
        ("{\"x\":9223372036854775808}", OpaqueBody::Unrepresentable),
        ("{\"x\":1,\"x\":2}", OpaqueBody::Unrepresentable),
        ("{\"x\":null,\"x\":2}", OpaqueBody::Unrepresentable),
        (
            "{\"nested\":{\"x\":1,\"x\":2}}",
            OpaqueBody::Unrepresentable,
        ),
        (
            "{\"x\":{\"__entity\":\"A::\\\"b\\\"\"}}",
            OpaqueBody::Unrepresentable,
        ),
        ("{\"x\":[{\"__extn\":{}}]}", OpaqueBody::Unrepresentable),
    ] {
        input.body = RequestBody::Buffered(bad.as_bytes().to_vec());
        assert_eq!(opacity(input.clone()), Some(kind), "{bad}");
    }
    input.body = RequestBody::Buffered(body.to_vec());
    for media in [
        Some("application/problem+json"),
        Some("application/x-www-form-urlencoded"),
        Some("multipart/form-data"),
        Some("text/json"),
        None,
    ] {
        input.content_type = media.map(str::to_owned);
        assert_eq!(
            opacity(input.clone()),
            Some(OpaqueBody::MediaType),
            "{media:?}"
        );
    }
}

#[test]
fn a_body_condition_admits_the_pinned_value_denies_others_and_denies_an_opaque_body() {
    let engine = PolicyEngine::new(
        r#"
        @id("allow") permit(principal, action, resource);
        @id("model-pin") forbid(principal, action, resource)
        when { context has request }
        unless { context.request has body
                 && context.request.body has model
                 && context.request.body.model == "typesafe/jev-1.13" };
        @id("canvas-pin") forbid(principal, action, resource)
        when { context has request }
        when { context.request.url.path == "/api/canvases.edit" }
        unless { context.request.body has canvas_id
                 && context.request.body.canvas_id == "F0C907QUHU7" };
    "#,
        &world(),
    )
    .expect("guarded body fences load");
    let decide = |path: &str, body: String| {
        let mut input = facts(Some(body.as_bytes()));
        input.path = path.to_owned();
        engine.authorize_http(
            capability_request("cpetersen", "cli-probe.upper", session()),
            input,
        )
    };
    for body in [DECIDE_BODY, CHAT_BODY] {
        let allowed = decide("/api/alpha/decisions", body.to_owned());
        assert!(allowed.allowed && !allowed.errors_present, "{allowed:?}");
        assert_eq!(allowed.opaque_body, None);
        let denied = decide(
            "/api/alpha/decisions",
            body.replace("typesafe/jev-1.13", "openai/gpt-6-luna-decisions"),
        );
        assert!(!denied.allowed && !denied.errors_present, "{denied:?}");
        assert_eq!(denied.determining_policy_ids, ["model-pin"]);
    }
    let canvas = |canvas: &str| {
        decide(
            "/api/canvases.edit",
            CANVAS_BODY.replace("F0C907QUHU7", canvas).replace(
                "\"canvas_id\"",
                "\"model\":\"typesafe/jev-1.13\",\"canvas_id\"",
            ),
        )
    };
    assert!(canvas("F0C907QUHU7").allowed);
    let other = canvas("F0OTHER");
    assert!(!other.allowed && !other.errors_present, "{other:?}");
    assert_eq!(other.determining_policy_ids, ["canvas-pin"]);

    let opaque = decide("/api/alpha/decisions", CHAT_BODY.replace("0.7", "0.12345"));
    assert!(!opaque.allowed && opaque.errors_present, "{opaque:?}");
    assert_eq!(opaque.opaque_body, Some(OpaqueBody::Unrepresentable));
    assert_eq!(opaque.erroring_policy_ids, ["model-pin"]);

    let mut form = facts(Some(b"channel=C0123"));
    form.content_type = Some("application/x-www-form-urlencoded".to_owned());
    let unread = PolicyEngine::new(
        r#"
        @id("allow") permit(principal, action, resource);
        @id("post-only") forbid(principal, action, resource)
        when { context has request }
        unless { context.request.method == "POST" };
    "#,
        &world(),
    )
    .expect("guarded method fence loads")
    .authorize_http(
        capability_request("cpetersen", "cli-probe.upper", session()),
        form,
    );
    assert!(unread.allowed && !unread.errors_present, "{unread:?}");
    assert_eq!(unread.opaque_body, Some(OpaqueBody::MediaType));
}

fn github_request(method: &str, host: &str, path: &str, body: RequestBody) -> HttpRequestFacts {
    HttpRequestFacts {
        method: method.into(),
        host: host.into(),
        path: path.into(),
        body,
        ..facts(None)
    }
}

fn github_target(method: &str, host: &str, path: &str) -> Option<serde_json::Value> {
    let body = RequestBody::Buffered(Vec::new());
    request_json(github_request(method, host, path, body))
        .get("github")
        .cloned()
}

fn graphql_target(body: &serde_json::Value) -> Option<serde_json::Value> {
    let body = RequestBody::Buffered(body.to_string().into_bytes());
    request_json(github_request("POST", "api.github.com", "/graphql", body))
        .get("github")
        .cloned()
}

#[test]
fn a_github_path_names_its_owner_and_repo_in_lowercase() {
    let both = json!({"owner": "acme-hq", "repo": "widgets"});
    let owner = json!({"owner": "acme-hq"});
    for (method, host, path, expected) in [
        (
            "GET",
            "api.github.com",
            "/repos/Acme-HQ/Widgets/pulls/3",
            &both,
        ),
        ("GET", "api.github.com", "/repos/ACME-hq/widgets", &both),
        ("GET", "api.github.com", "/repos/Acme%2DHQ/Widgets", &both),
        ("GET", "api.github.com", "/repos/%41cme-HQ/Widget%73", &both),
        (
            "GET",
            "api.github.com",
            "/repos/Acme-HQ/Widgets/contents//x",
            &both,
        ),
        ("GET", "api.github.com", "/orgs/Acme-HQ/repos", &owner),
        ("GET", "api.github.com", "/users/Acme-HQ", &owner),
        ("GET", "github.com", "/Acme-HQ/Widgets.git/info/refs", &both),
        (
            "POST",
            "github.com",
            "/Acme-HQ/Widgets.git/git-upload-pack",
            &both,
        ),
        (
            "GET",
            "github.com",
            "/Acme-HQ/Widgets%2Egit/info/refs",
            &both,
        ),
        ("GET", "github.com", "/Acme-HQ/Widgets/info/refs", &both),
        ("GET", "github.com", "/Acme-HQ/Widgets//info/refs", &both),
        ("GET", "github.com", "/orgs/Acme-HQ/repositories", &owner),
        ("GET", "github.com", "/%6Frgs/Acme-HQ/people", &owner),
        ("GET", "github.com", "/Acme-HQ", &owner),
        ("GET", "github.com", "/Acme-HQ/", &owner),
    ] {
        assert_eq!(
            github_target(method, host, path).as_ref(),
            Some(expected),
            "{host}{path}"
        );
    }
    let mut clone = github_request(
        "GET",
        "github.com",
        "/Acme-HQ/Widgets.git/info/refs",
        RequestBody::Buffered(Vec::new()),
    );
    clone.query = "service=git-upload-pack".into();
    let request = request_json(clone);
    assert_eq!(request["github"], both);
    assert_eq!(request["url"]["path"], "/Acme-HQ/Widgets.git/info/refs");
}

#[test]
fn only_one_git_suffix_is_stripped_and_only_from_a_github_com_repo() {
    for (host, path, repo) in [
        ("github.com", "/acme/Widgets.git.git", "widgets.git"),
        ("api.github.com", "/repos/acme/Widgets.git", "widgets.git"),
    ] {
        assert_eq!(
            github_target("GET", host, path),
            Some(json!({"owner": "acme", "repo": repo})),
            "{host}{path}"
        );
    }
    assert_eq!(github_target("GET", "github.com", "/acme/.git"), None);
}

#[test]
fn a_request_that_names_no_valid_github_owner_has_no_github_field() {
    for (host, path) in [
        ("api.github.com", "/"),
        ("api.github.com", "/repositories/123/pulls"),
        ("api.github.com", "/search/code"),
        ("api.github.com", "/user/repos"),
        ("api.github.com", "/installation/repositories"),
        ("api.github.com", "/repos/Acme-HQ"),
        ("api.github.com", "/repos/Acme-HQ/"),
        ("api.github.com", "/repos//Acme-HQ/x"),
        ("api.github.com", "/repos/Acme-HQ//x"),
        ("api.github.com", "/repos/Acm\u{e9}/x"),
        ("api.github.com", "/repos/Acm%C3%A9/x"),
        ("api.github.com", "/repos/Acme%FF/x"),
        ("api.github.com", "/repos/Acme%252DHQ/x"),
        ("api.github.com", "/repos/Acme%2FWidgets/x"),
        ("api.github.com", "/repos/Acme%zz/x"),
        ("api.github.com", "/repos/Acme_HQ/x"),
        ("api.github.com", "/repos/Acme-HQ/wid%20gets"),
        ("api.github.com", "/orgs//Acme-HQ"),
        ("github.com", "/"),
        ("github.com", "//Acme-HQ/Widgets"),
        ("github.com", "/Acme-HQ//Widgets"),
        ("example.com", "/repos/Acme-HQ/Widgets"),
        ("uploads.github.com", "/repos/Acme-HQ/Widgets"),
    ] {
        assert_eq!(github_target("GET", host, path), None, "{host}{path}");
    }
}

#[test]
fn a_github_name_over_its_length_limit_gives_no_field() {
    let (owner, repo) = ("O".repeat(39), "R".repeat(100));
    assert_eq!(
        github_target("GET", "github.com", &format!("/{owner}/{repo}.git")),
        Some(json!({"owner": "o".repeat(39), "repo": "r".repeat(100)}))
    );
    for path in [format!("/{owner}O/{repo}"), format!("/{owner}/{repo}R")] {
        assert_eq!(github_target("GET", "github.com", &path), None, "{path}");
    }
}

#[test]
fn graphql_variables_name_the_owner_and_repo_or_give_no_field() {
    let both = json!({"owner": "acme-hq", "repo": "widgets"});
    for (variables, expected) in [
        (
            json!({"owner": "Acme-HQ", "name": "Widgets", "after": null}),
            Some(&both),
        ),
        (json!({"owner": "Acme-HQ", "repo": "Widgets"}), Some(&both)),
        (
            json!({"owner": "Acme-HQ", "repo": "Widgets", "name": "WIDGETS"}),
            Some(&both),
        ),
        (
            json!({"owner": "Acme-HQ"}),
            Some(&json!({"owner": "acme-hq"})),
        ),
        (
            json!({"owner": "Acme-HQ", "repo": "Widgets", "name": "Gears"}),
            None,
        ),
        (json!({"owner": "Acme-HQ", "repo": 7}), None),
        (
            json!({"owner": "Acme-HQ", "repo": "Widgets", "name": 7}),
            None,
        ),
        (json!({"owner": "Acme%2DHQ", "name": "Widgets"}), None),
        (json!({"owner": ["Acme-HQ"], "name": "Widgets"}), None),
        (json!({"name": "Widgets"}), None),
        (json!("Acme-HQ"), None),
    ] {
        let body = json!({"query": "query { viewer { login } }", "variables": variables});
        assert_eq!(graphql_target(&body).as_ref(), expected, "{body}");
    }
    assert_eq!(graphql_target(&json!({"query": "{ viewer }"})), None);
}

#[test]
fn a_graphql_request_policy_cannot_read_has_no_github_field_and_stays_opaque() {
    let body = br#"{"query":"q","variables":{"owner":"Acme-HQ","name":"Widgets"}}"#;
    let readable = github_request(
        "POST",
        "api.github.com",
        "/graphql",
        RequestBody::Buffered(body.to_vec()),
    );
    assert!(request_json(readable.clone()).get("github").is_some());

    let mut streamed = readable.clone();
    streamed.body = RequestBody::Streamed;
    let mut text = readable.clone();
    text.content_type = Some("text/plain".into());
    for (input, kind) in [
        (streamed, OpaqueBody::Streamed),
        (text, OpaqueBody::MediaType),
    ] {
        assert_eq!(opacity(input.clone()), Some(kind));
        assert!(request_json(input).get("github").is_none(), "{kind:?}");
    }

    let mut get = readable;
    get.method = "GET".into();
    assert!(request_json(get).get("github").is_none());
}

#[test]
fn a_github_fence_holds_however_the_request_spells_the_name() {
    let decide = |fence: &str, host: &str, path: &str| {
        let policy = format!(
            r#"
            @id("allow") permit(principal, action, resource);
            @id("fence") forbid(principal, action, resource)
            when {{ context has request }}
            {fence};
        "#
        );
        let decision = PolicyEngine::new(&policy, &world())
            .expect("guarded GitHub fence loads")
            .authorize_http(
                capability_request("cpetersen", "cli-probe.upper", session()),
                github_request("GET", host, path, RequestBody::Buffered(Vec::new())),
            );
        assert!(!decision.errors_present, "{host}{path}: {decision:?}");
        decision.allowed
    };

    let named =
        r#"when { context.request has github && context.request.github.owner == "acme-hq" }"#;
    assert!(!decide(named, "api.github.com", "/repos/ACME-HQ/Widgets"));
    assert!(!decide(named, "api.github.com", "/repos/Acme%2DHQ/Widgets"));
    assert!(!decide(
        named,
        "github.com",
        "/Acme-HQ/Widgets.git/info/refs"
    ));
    assert!(decide(named, "api.github.com", "/repos/other/x"));
    assert!(decide(named, "api.github.com", "/repositories/123"));

    let unnamed =
        r#"when { context.request.url.host == "api.github.com" && !(context.request has github) }"#;
    assert!(!decide(unnamed, "api.github.com", "/repositories/123"));
    assert!(decide(unnamed, "api.github.com", "/repos/other/x"));

    let only =
        r#"unless { context.request has github && context.request.github.owner == "acme-hq" }"#;
    assert!(decide(only, "api.github.com", "/repos/Acme-HQ/Widgets"));
    assert!(!decide(only, "api.github.com", "/repos/other/x"));
    assert!(!decide(only, "api.github.com", "/repositories/123"));
}

#[test]
fn guarded_forbid_is_inert_without_request_but_sees_request_facts() {
    let engine = PolicyEngine::new(
        r#"
        @id("allow") permit(principal, action, resource);
        @id("guard") forbid(principal, action, resource)
        when { context has request }
        when { context.request.method == "POST" && context.request.url.host == "example.com" };
    "#,
        &world(),
    )
    .expect("request guard loads");
    let invocation = engine.authorize(capability_request(
        "cpetersen",
        "cli-probe.upper",
        session(),
    ));
    assert!(invocation.allowed);
    assert!(!invocation.errors_present);
    assert!(
        !engine
            .authorize_http(
                capability_request("cpetersen", "cli-probe.upper", session()),
                facts(None)
            )
            .allowed
    );
}

#[test]
fn request_shape_refuses_every_parsed_violation_in_both_loading_modes() {
    let source = r#"
        @id("wrong-permit")
        permit(principal == Dekopon::Principal::"cpetersen", action, resource)
        when { context.request.method == "POST" };
        @id("missing-guard")
        forbid(principal == Dekopon::Principal::"direct-caller", action, resource)
        when { context.request has body };
        @id("late-guard")
        forbid(principal, action, resource)
        when { context.via == "gateway" }
        when { context has request }
        unless { context.request.method == "POST" };
    "#;
    for error in [
        PolicyEngine::new(source, &world()).expect_err("strict rejects all invalid shapes"),
        PolicyEngine::new_lenient(source, &world())
            .expect_err("lenient rejects all invalid shapes"),
    ] {
        assert!(
            matches!(error, PolicyBuildError::InvalidRequestShapes { policies }
            if policies == ["late-guard", "missing-guard", "wrong-permit"])
        );
    }
}

#[test]
fn a_guarded_request_forbid_with_unless_loads_without_weakening_ordinary_validation() {
    let guarded = r#"
        @id("request-fence")
        forbid(principal, action, resource)
        when { context has request }
        unless { context.request.method == "POST" };
    "#;
    for engine in [
        PolicyEngine::new(guarded, &world()).expect("strict accepts request guard"),
        PolicyEngine::new_lenient(guarded, &world())
            .expect("lenient accepts request guard")
            .0,
    ] {
        assert_eq!(engine.policy_count(), 1);
    }
    let invalid_ordinary = format!(
        r#"{guarded}
        @id("ordinary-invalid")
        permit(principal, action, resource)
        when {{ context.nonexistent == "value" }};
    "#
    );
    assert!(matches!(
        PolicyEngine::new(&invalid_ordinary, &world())
            .expect_err("ordinary policy still gets strict schema validation"),
        PolicyBuildError::Validation { .. }
    ));
}

#[test]
fn a_parse_failure_has_a_cedar_diagnostic_and_no_invented_policy_ids() {
    let malformed = r#"@id("looks-valid") forbid(principal, action, resource) when {"#;
    for error in [
        PolicyEngine::new(malformed, &world()).expect_err("strict parse fails"),
        PolicyEngine::new_lenient(malformed, &world()).expect_err("lenient parse fails"),
    ] {
        assert!(matches!(error, PolicyBuildError::Parse { messages, .. }
            if !messages.is_empty() && messages.iter().all(|message| !message.is_empty() && !message.contains("policy0") && !message.contains("InvalidRequestShapes"))));
    }
}

#[test]
fn every_cedar_parse_error_is_reported_in_both_modes() {
    let malformed = "allow(principal, action, resource); deny(principal, action, resource);";
    for error in [
        PolicyEngine::new(malformed, &world()).expect_err("strict parse fails"),
        PolicyEngine::new_lenient(malformed, &world()).expect_err("lenient parse fails"),
    ] {
        assert!(matches!(error, PolicyBuildError::Parse { messages, .. } if messages.len() == 2));
    }
}

#[test]
fn empty_policy_text_is_valid_and_permits_nothing() {
    for source in ["", "   \n\t  "] {
        let engine = PolicyEngine::new(source, &world()).expect("empty policy text is valid");
        assert_eq!(engine.policy_count(), 0);
        assert_eq!(engine.referenced_capabilities().count(), 0);
        let decision = engine.authorize(capability_request(
            "cpetersen",
            "cli-probe.upper",
            session(),
        ));
        assert_eq!(decision, PolicyDecision::default());
        assert!(!decision.allowed);
        assert!(!decision.errors_present);
    }
}

#[test]
fn undeclared_names_refuse_construction() {
    let source = r#"@id("names-nobody")
        permit(principal == Dekopon::Principal::"nobody",
               action == Dekopon::Action::"cli-probe.upper",
               resource == Dekopon::Provider::"cli-probe");"#;
    for error in [
        PolicyEngine::new(source, &world()).expect_err("strict refuses an undeclared principal"),
        PolicyEngine::new_lenient(source, &world())
            .expect_err("lenient refuses an undeclared principal"),
    ] {
        assert!(
            matches!(
                error,
                PolicyBuildError::UnknownPrincipal { ref principal, .. } if principal == "nobody"
            ),
            "{error:?}"
        );
    }

    let unknown_provider = PolicyEngine::new(
        r#"@id("names-github")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"github");"#,
        &world(),
    )
    .expect_err("an undeclared provider must refuse startup");
    assert!(matches!(
        unknown_provider,
        PolicyBuildError::Validation { .. } | PolicyBuildError::UnknownProvider { .. }
    ));

    let unknown_action = PolicyEngine::new(
        r#"@id("names-gh-pull-request-approve")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"gh.pull-request.approve",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect_err("an undeclared action must refuse startup");
    assert!(matches!(
        unknown_action,
        PolicyBuildError::Validation { .. } | PolicyBuildError::UnknownAction { .. }
    ));

    let unknown_type = PolicyEngine::new(
        r#"@id("names-robot-hal")
           permit(principal == Dekopon::Robot::"hal",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect_err("an undeclared entity type must refuse startup");
    assert!(matches!(
        unknown_type,
        PolicyBuildError::Validation { .. } | PolicyBuildError::UnknownEntityType { .. }
    ));
}

#[test]
fn a_direct_peer_is_refused_every_action_and_an_attested_session_meets_policy() {
    let engine = PolicyEngine::new(
        r#"
        @id("attested-upper")
        permit(principal == Dekopon::Principal::"cpetersen",
               action == Dekopon::Action::"cli-probe.upper",
               resource == Dekopon::Provider::"cli-probe")
        when { context.via == "dekopon-gatewayd" };

        @id("direct-everything")
        permit(principal == Dekopon::Principal::"direct-caller", action, resource);
        "#,
        &world_with_secret(),
    )
    .expect("the workflow policy set validates");

    let attested = engine.authorize(capability_request(
        "cpetersen",
        "cli-probe.upper",
        session(),
    ));
    assert!(attested.allowed);
    assert_eq!(attested.determining_policy_ids, ["attested-upper"]);
    assert!(
        !engine
            .authorize(secret_request("cpetersen", session()))
            .allowed
    );
    assert!(
        !engine
            .authorize(capability_request(
                "cpetersen",
                "cli-probe.upper",
                via("someone-elses-gateway"),
            ))
            .allowed
    );

    let no_agent = PolicyContext {
        via: Some("dekopon-gatewayd".to_owned()),
        ..PolicyContext::default()
    };
    for (context, why) in [
        (PolicyContext::default(), "no attestation"),
        (no_agent, "an attestation naming no agent"),
    ] {
        for request in [
            capability_request("direct-caller", "cli-probe.reverse", context.clone()),
            prompt_request("direct-caller", "reviewer", context.clone()),
            secret_request("direct-caller", context.clone()),
        ] {
            let decision = engine.authorize(request);
            assert!(!decision.allowed, "{why}");
            assert!(decision.errors_present, "{why}");
            assert!(decision.refusal.is_some(), "{why}");
            assert!(decision.determining_policy_ids.is_empty(), "{why}");
        }
    }
}

#[test]
fn agent_prompt_matches_the_named_agent_only() {
    let engine = PolicyEngine::new(
        r#"
        @id("prompt-gate")
        permit(principal == Dekopon::Principal::"cpetersen",
               action == Dekopon::Action::"agent.prompt",
               resource == Dekopon::Agent::"pr-summarizer-linter")
        when { context.via == "dekopon-gatewayd" };
        "#,
        &world(),
    )
    .expect("the agent gate validates");

    for (principal, agent, allowed) in [
        ("cpetersen", "pr-summarizer-linter", true),
        ("cpetersen", "some-other-agent", false),
        ("direct-caller", "pr-summarizer-linter", false),
    ] {
        let decision = engine.authorize(prompt_request(principal, agent, session()));
        assert_eq!(decision.allowed, allowed, "{principal}: {agent}");
        if allowed {
            assert_eq!(decision.determining_policy_ids, ["prompt-gate"]);
        }
    }
    assert_eq!(
        engine.referenced_capabilities().count(),
        0,
        "agent.prompt is not a capability and needs no constraint set"
    );
}

#[test]
fn forbid_overrides_permit_and_is_reported_as_the_reason() {
    let source = r#"
        @id("broad-permit")
        permit(principal == Dekopon::Principal::"cpetersen",
               action in [Dekopon::Action::"cli-probe.upper", Dekopon::Action::"cli-probe.reverse"],
               resource == Dekopon::Provider::"cli-probe");"#;
    assert_eq!(
        PolicyEngine::new(source, &world())
            .expect("an action list validates")
            .referenced_capabilities()
            .map(|capability| capability.as_str())
            .collect::<Vec<_>>(),
        ["cli-probe.reverse", "cli-probe.upper"]
    );
    let source = format!(
        r#"{source}
        @id("no-reverse")
        forbid(principal == Dekopon::Principal::"cpetersen",
               action == Dekopon::Action::"cli-probe.reverse",
               resource == Dekopon::Provider::"cli-probe");
        "#
    );
    let (lenient, unresolved) =
        PolicyEngine::new_lenient(&source, &world()).expect("world declares all");
    assert!(unresolved.is_empty(), "{unresolved:?}");
    for engine in [
        PolicyEngine::new(&source, &world()).expect("permit and forbid coexist"),
        lenient,
    ] {
        let permitted = engine.authorize(capability_request(
            "cpetersen",
            "cli-probe.upper",
            session(),
        ));
        assert!(permitted.allowed);
        assert_eq!(permitted.determining_policy_ids, ["broad-permit"]);

        let forbidden = engine.authorize(capability_request(
            "cpetersen",
            "cli-probe.reverse",
            session(),
        ));
        assert!(!forbidden.allowed);
        assert_eq!(forbidden.determining_policy_ids, ["no-reverse"]);
    }
}

#[test]
fn an_unconstrained_action_scope_names_no_capability() {
    let engine = PolicyEngine::new(
        r#"@id("cpetersen-unconstrained")
           permit(principal == Dekopon::Principal::"cpetersen", action, resource);"#,
        &world(),
    )
    .expect("an unconstrained scope validates");
    assert_eq!(engine.referenced_capabilities().count(), 0);
    assert!(
        engine
            .authorize(capability_request(
                "cpetersen",
                "cli-probe.upper",
                session()
            ))
            .allowed
    );
}

#[test]
fn source_and_count_bounds_fail_closed() {
    let oversized = "x".repeat(MAX_POLICY_BYTES + 1);
    assert!(matches!(
        PolicyEngine::new(&oversized, &world()).expect_err("oversized source is refused"),
        PolicyBuildError::PolicyTooLarge { .. }
    ));

    assert!(matches!(
        PolicyEngine::new("this is not cedar", &world())
            .expect_err("unparseable source is refused"),
        PolicyBuildError::Parse { .. }
    ));

    assert!(matches!(
        PolicyEngine::new(
            r#"permit(principal == ?principal,
                      action == Dekopon::Action::"cli-probe.upper",
                      resource == Dekopon::Provider::"cli-probe");"#,
            &world(),
        )
        .expect_err("an unlinked template is refused"),
        PolicyBuildError::TemplateUnsupported
    ));
}

#[test]
fn a_statement_without_an_id_refuses_construction() {
    let err = PolicyEngine::new(
        r#"permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect_err("a statement with no @id must refuse startup");
    assert!(matches!(err, PolicyBuildError::MissingPolicyId { .. }));
}

#[test]
fn policy_identifiers_are_bounded_and_unique() {
    let duplicate = PolicyEngine::new(
        r#"
        @id("same")
        permit(principal == Dekopon::Principal::"cpetersen",
               action == Dekopon::Action::"cli-probe.upper",
               resource == Dekopon::Provider::"cli-probe");
        @id("same")
        permit(principal == Dekopon::Principal::"direct-caller",
               action == Dekopon::Action::"cli-probe.upper",
               resource == Dekopon::Provider::"cli-probe");
        "#,
        &world(),
    )
    .expect_err("two policies must not share one name");
    assert!(matches!(
        duplicate,
        PolicyBuildError::DuplicatePolicyId { ref policy } if policy == "same"
    ));

    let invalid = PolicyEngine::new(
        r#"
        @id("has a space")
        permit(principal == Dekopon::Principal::"cpetersen",
               action == Dekopon::Action::"cli-probe.upper",
               resource == Dekopon::Provider::"cli-probe");
        "#,
        &world(),
    )
    .expect_err("a policy name must be a portable identifier");
    assert!(matches!(invalid, PolicyBuildError::InvalidPolicyId { .. }));
}

#[test]
fn digest_is_stable_across_formatting_and_moves_with_meaning() {
    let compact = r#"@id("cpetersen-upper") permit(principal == Dekopon::Principal::"cpetersen",action == Dekopon::Action::"cli-probe.upper",resource == Dekopon::Provider::"cli-probe");"#;
    let spaced = "
        @id(\"cpetersen-upper\")
        permit(
            principal == Dekopon::Principal::\"cpetersen\",
            action    == Dekopon::Action::\"cli-probe.upper\",
            resource  == Dekopon::Provider::\"cli-probe\"
        );
    ";
    let baseline = PolicyEngine::new(compact, &world()).expect("compact source builds");
    let reformatted = PolicyEngine::new(spaced, &world()).expect("spaced source builds");
    assert_eq!(baseline.digest(), reformatted.digest());
    assert!(baseline.digest().starts_with("sha256:"));
    assert_eq!(baseline.digest().len(), "sha256:".len() + 64);
    let rendered = format!("{baseline:?}");
    assert!(rendered.contains(baseline.digest()));
    assert!(!rendered.contains("permit"));
    assert!(!rendered.contains("cpetersen"));

    let different_policy = PolicyEngine::new(
        r#"@id("direct-caller-upper")
           permit(principal == Dekopon::Principal::"direct-caller",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect("a different policy builds");
    assert_ne!(baseline.digest(), different_policy.digest());

    let wider = PolicyWorld::new(
        ["cpetersen", "direct-caller", "someone-else"]
            .map(|name| name.parse().expect("valid principal fixture")),
        world().capabilities,
    )
    .expect("a wider world builds");
    assert_ne!(
        baseline.digest(),
        PolicyEngine::new(compact, &wider)
            .expect("the same text builds against a wider world")
            .digest()
    );

    assert_ne!(
        baseline.digest(),
        PolicyEngine::new("", &world())
            .expect("empty text builds")
            .digest()
    );
}

#[test]
fn world_construction_rejects_duplicates_and_reserved_names() {
    let duplicate = PolicyWorld::new(
        ["cpetersen".parse().expect("valid principal fixture")],
        [
            (
                "cli-probe.upper".parse().expect("valid capability fixture"),
                "cli-probe".parse().expect("valid provider fixture"),
            ),
            (
                "cli-probe.upper".parse().expect("valid capability fixture"),
                "other".parse().expect("valid provider fixture"),
            ),
        ],
    )
    .expect_err("one capability must not route to two providers");
    assert!(matches!(
        duplicate,
        PolicyBuildError::WorldConflicts { reserved, duplicates }
            if reserved.is_empty() && duplicates == vec!["cli-probe.upper".parse().expect("valid id")]
    ));

    for action in [AGENT_PROMPT_ACTION, SECRET_USE_ACTION] {
        let reserved = PolicyWorld::new(
            ["cpetersen".parse().expect("valid principal fixture")],
            [(
                action
                    .parse()
                    .expect("fixed action is a syntactically valid capability id"),
                "agent".parse().expect("valid provider fixture"),
            )],
        )
        .expect_err("a capability must not shadow a fixed action");
        assert!(matches!(reserved,
            PolicyBuildError::WorldConflicts { reserved, duplicates }
                if duplicates.is_empty() && reserved == vec![action.parse().expect("valid id")]
        ));
    }
}

#[test]
fn the_conversation_record_gates_every_action() {
    fn chat(kind: &str, container: Option<&str>, id: &str, thread: Option<&str>) -> PolicyContext {
        PolicyContext {
            transport_kind: Some("discord".to_owned()),
            transport: Some("elote-logs".to_owned()),
            conversation: Some(super::PolicyConversation {
                kind: kind.to_owned(),
                container: container.map(str::to_owned),
                id: id.to_owned(),
                thread: thread.map(str::to_owned),
            }),
            ..session()
        }
    }

    let source = r#"
@id("images-in-the-routed-channel")
permit(
  principal == Dekopon::Principal::"cpetersen",
  action == Dekopon::Action::"cli-probe.upper",
  resource == Dekopon::Provider::"cli-probe"
) when {
  context.via == "dekopon-gatewayd"
  && context has conversation && ["channel", "thread"].contains(context.conversation.kind)
  && context.conversation.id == "1338356895504793623"
};

@id("prompting-inside-the-lange-guild")
permit(
  principal == Dekopon::Principal::"cpetersen",
  action == Dekopon::Action::"agent.prompt",
  resource == Dekopon::Agent::"lange-family"
) when {
  context has conversation
  && context.conversation has container
  && context.conversation.container == "1153119165809434697"
};
"#;
    let engine = PolicyEngine::new(source, &world()).expect("the guarded statements validate");

    for (context, allowed, why) in [
        (
            chat(
                "channel",
                Some("1153119165809434697"),
                "1338356895504793623",
                None,
            ),
            true,
            "a routed channel message",
        ),
        (
            chat(
                "thread",
                Some("1153119165809434697"),
                "1338356895504793623",
                Some("456"),
            ),
            true,
            "a thread under it",
        ),
        (
            chat("directMessage", None, "1338356895504793623", None),
            false,
            "the same id in a direct message is not the channel",
        ),
        (
            chat("channel", Some("1153119165809434697"), "999", None),
            false,
            "another channel",
        ),
        (session(), false, "a session outside any conversation"),
    ] {
        let decision =
            engine.authorize(capability_request("cpetersen", "cli-probe.upper", context));
        assert_eq!(decision.allowed, allowed, "{why}");
        if allowed {
            assert_eq!(
                decision.determining_policy_ids,
                vec!["images-in-the-routed-channel".to_owned()]
            );
        }
    }

    for (container, allowed) in [(Some("1153119165809434697"), true), (None, false)] {
        let decision = engine.authorize(prompt_request(
            "cpetersen",
            "lange-family",
            chat("channel", container, "1153119166446981193", None),
        ));
        assert_eq!(decision.allowed, allowed, "{container:?}");
    }
}

#[test]
fn owner_policy_can_keep_writes_to_turns_a_person_typed() {
    let source = r#"
@id("typed-only")
permit(
  principal == Dekopon::Principal::"cpetersen",
  action == Dekopon::Action::"cli-probe.upper",
  resource == Dekopon::Provider::"cli-probe"
) when { context has trigger && context.trigger == "message" };
"#;
    let engine = PolicyEngine::new(source, &world()).expect("the trigger gate validates");
    for (trigger, allowed) in [("message", true), ("wake", false)] {
        let context = PolicyContext {
            trigger: Some(trigger.to_owned()),
            ..session()
        };
        let decision =
            engine.authorize(capability_request("cpetersen", "cli-probe.upper", context));
        assert_eq!(decision.allowed, allowed, "{trigger}");
    }
}

#[test]
fn a_retired_or_unguarded_context_attribute_fails_validation() {
    PolicyEngine::new(
        r#"@id("upper-checks-effect")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe")
           when { context.effect == "read-only" };"#,
        &world(),
    )
    .expect("a capability action always carries its classification");
    for (source, why) in [
        (
            r#"@id("prompt-checks-effect")
               permit(principal == Dekopon::Principal::"cpetersen",
                      action == Dekopon::Action::"agent.prompt",
                      resource == Dekopon::Agent::"reviewer")
               when { context.effect == "read-only" };"#,
            "agent.prompt carries no effect attribute",
        ),
        (
            r#"@id("guards-event")
               permit(principal, action == Dekopon::Action::"cli-probe.upper", resource)
               when { context.event.repo == "widget" };"#,
            "event needs a has guard",
        ),
        (
            r#"@id("guards-number")
               permit(principal, action == Dekopon::Action::"cli-probe.upper", resource)
               when { context has event && context.event.number == 42 };"#,
            "event number needs its own has guard",
        ),
        (
            r#"@id("guards-container")
               permit(principal, action == Dekopon::Action::"cli-probe.upper", resource) when {
                 context has conversation
                 && context.conversation.container == "1153119165809434697"
               };"#,
            "`container` is optional, so it needs `context.conversation has container`",
        ),
        (
            r#"@id("guards-retired-channel")
               permit(principal, action == Dekopon::Action::"cli-probe.upper", resource) when {
                 context.channel == "1338356895504793623"
               };"#,
            "`context.channel` is gone; the id lives at `context.conversation.id`",
        ),
        (
            r#"@id("guards-conversation-as-string")
               permit(principal, action == Dekopon::Action::"cli-probe.upper", resource) when {
                 context has conversation && context.conversation == "1338356895504793623"
               };"#,
            "the conversation is a record, never a string",
        ),
    ] {
        let error = PolicyEngine::new(source, &world()).expect_err(why);
        assert!(
            matches!(error, PolicyBuildError::Validation { .. }),
            "{why}: {error}"
        );
    }
}

#[test]
fn a_has_guarded_read_of_the_retired_channel_attribute_loads_and_then_never_fires() {
    let source = r#"
@id("stale-channel-pin")
permit(
  principal == Dekopon::Principal::"cpetersen",
  action == Dekopon::Action::"cli-probe.upper",
  resource == Dekopon::Provider::"cli-probe"
) when {
  context.via == "dekopon-gatewayd"
  && context has channel && context.channel == "1338356895504793623"
};
"#;
    let engine = PolicyEngine::new(source, &world())
        .expect("a guarded read of an absent attribute is not a validation error");
    assert_eq!(engine.policy_count(), 1);

    let context = PolicyContext {
        conversation: Some(super::PolicyConversation {
            kind: "channel".to_owned(),
            container: None,
            id: "1338356895504793623".to_owned(),
            thread: None,
        }),
        ..session()
    };
    let decision = engine.authorize(capability_request("cpetersen", "cli-probe.upper", context));
    assert!(
        !decision.allowed,
        "the statement still names an attribute nothing stamps, so it can never permit"
    );
    assert!(
        !decision.errors_present,
        "a short-circuited `has` is a false condition rather than an evaluation failure"
    );
}

#[test]
fn every_action_declares_exactly_these_context_attributes() {
    let mut prompt_context = json!({
        "type": "Record",
        "attributes": {
            "subject": { "type": "String", "required": false },
            "transportKind": { "type": "String", "required": false },
            "transport": { "type": "String", "required": false },
            "trigger": { "type": "String", "required": false },
            "startedBy": { "type": "String", "required": false },
            "conversation": {
                "type": "Record",
                "required": false,
                "attributes": {
                    "kind": { "type": "String" },
                    "container": { "type": "String", "required": false },
                    "id": { "type": "String" },
                    "thread": { "type": "String", "required": false },
                },
            },
            "via": { "type": "String" },
            "agent": { "type": "String" },
        }
    });
    prompt_context["attributes"]["github"] = super::github::schema();
    prompt_context["attributes"]["comment"] = json!({
        "type": "Record", "required": false,
        "attributes": {
            "owner": { "type": "String" },
            "repo": { "type": "String" },
            "number": { "type": "Long" }
        }
    });
    let mut capability_context = prompt_context.clone();
    for name in ["effect", "risk"] {
        capability_context["attributes"][name] = json!({ "type": "String" });
    }
    capability_context["attributes"]["event"] = json!({
        "type": "Record", "required": false,
        "attributes": {
            "source": { "type": "String" },
            "owner": { "type": "String" },
            "repo": { "type": "String" },
            "number": { "type": "Long", "required": false },
        }
    });
    let mut secret_context = prompt_context.clone();
    for name in ["capability", "provider", "sink", "selection"] {
        secret_context["attributes"][name] = json!({ "type": "String" });
    }

    let schema = world_with_secret().schema_json();
    let actions = schema["Dekopon"]["actions"]
        .as_object()
        .expect("the schema renders an action map");
    assert_eq!(
        actions.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "cli-probe.reverse",
            "cli-probe.upper",
            "cli-probe:*",
            AGENT_PROMPT_ACTION,
            SECRET_USE_ACTION
        ],
        "the world's two capabilities, their provider group and the two fixed actions"
    );
    for (action, expected) in [
        ("cli-probe.upper", &capability_context),
        ("cli-probe.reverse", &capability_context),
        (AGENT_PROMPT_ACTION, &prompt_context),
        (SECRET_USE_ACTION, &secret_context),
    ] {
        assert_eq!(
            &actions[action]["appliesTo"]["context"], expected,
            "{action} context"
        );
    }
}

#[test]
fn tolerating_an_unloaded_capability_leaves_the_rest_of_the_policy_granting() {
    let text = r#"@id("workflow")
        permit(principal == Dekopon::Principal::"cpetersen",
               action in [Dekopon::Action::"cli-probe.upper",
                          Dekopon::Action::"gh.pull-request.approve"],
               resource == Dekopon::Provider::"cli-probe");"#;

    let (engine, unresolved) =
        PolicyEngine::new_lenient(text, &world()).expect("an unloaded capability is tolerated");

    assert_eq!(unresolved.len(), 1, "{unresolved:?}");
    assert_eq!(unresolved[0].name, "gh.pull-request.approve");
    assert_eq!(unresolved[0].kind, UnresolvedKind::Capability);
    assert_eq!(unresolved[0].policy, "workflow");
    assert_eq!(
        engine
            .referenced_capabilities()
            .map(|capability| capability.as_str())
            .collect::<Vec<_>>(),
        ["cli-probe.upper"]
    );

    assert!(
        engine
            .authorize(capability_request(
                "cpetersen",
                "cli-probe.upper",
                session()
            ))
            .allowed,
        "the loaded capability in a tolerating policy must still be granted"
    );
}

#[test]
fn strict_construction_refuses_precisely_what_lenient_tolerates() {
    let text = r#"@id("cpetersen-gh-approve")
                  permit(principal == Dekopon::Principal::"cpetersen",
                          action == Dekopon::Action::"gh.pull-request.approve",
                          resource == Dekopon::Provider::"gh");"#;

    let strict = PolicyEngine::new(text, &world()).expect_err("strict mode refuses an absent name");
    assert!(
        matches!(
            strict,
            PolicyBuildError::UnknownAction { .. } | PolicyBuildError::UnknownProvider { .. }
        ),
        "{strict:?}"
    );

    let (_, unresolved) =
        PolicyEngine::new_lenient(text, &world()).expect("lenient mode tolerates");
    assert_eq!(unresolved.len(), 2, "{unresolved:?}");
    let mut kinds = unresolved
        .iter()
        .map(|entry| entry.kind)
        .collect::<Vec<_>>();
    kinds.sort_unstable();
    assert_eq!(
        kinds,
        [UnresolvedKind::Capability, UnresolvedKind::Provider],
        "both the action and the resource are provider-derived"
    );
}

#[test]
fn an_unparseable_name_gets_the_specific_error_even_when_lenient() {
    let action = PolicyEngine::new_lenient(
        r#"@id("names-gh-read")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"GH.Read",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect_err("a name outside the grammar refuses startup even when lenient");
    assert!(
        matches!(action, PolicyBuildError::UnknownAction { ref action, .. } if action == "GH.Read"),
        "{action:?}"
    );

    let provider = PolicyEngine::new_lenient(
        r#"@id("names-a-malformed-provider")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"Not A Provider");"#,
        &world(),
    )
    .expect_err("a provider name outside the grammar refuses startup even when lenient");
    assert!(
        matches!(
            provider,
            PolicyBuildError::UnknownProvider { ref provider, .. } if provider == "Not A Provider"
        ),
        "{provider:?}"
    );
}

#[test]
fn a_malformed_principal_is_not_reported_as_merely_undeclared() {
    let error = PolicyEngine::new(
        r#"@id("names-ops-team")
           permit(principal == Dekopon::Principal::"Ops Team",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect_err("a malformed principal must refuse startup");
    let PolicyBuildError::MalformedPrincipal {
        ref principal,
        ref source,
        ..
    } = error
    else {
        panic!("{error:?}");
    };
    assert_eq!(principal, "Ops Team");
    assert!(
        source.to_string().contains('O'),
        "the parse error names the offending character: {source}"
    );
}

#[test]
fn a_request_the_schema_cannot_express_says_so() {
    let engine = PolicyEngine::new(
        r#"@id("cpetersen-upper")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe");"#,
        &world(),
    )
    .expect("the world declares everything this policy names");

    let decision = engine.authorize(capability_request(
        "cpetersen",
        "gh.pull-request.approve",
        session(),
    ));
    assert!(!decision.allowed);
    assert!(decision.errors_present);
    let refusal = decision
        .refusal
        .expect("a request the schema cannot express explains itself");
    assert!(
        refusal.contains("gh.pull-request.approve"),
        "the refusal names the undeclared action: {refusal}"
    );

    assert!(
        engine
            .authorize(capability_request(
                "direct-caller",
                "cli-probe.upper",
                session()
            ))
            .refusal
            .is_none()
    );
}

#[test]
fn a_family_report_combines_flags_for_each_policy_once() {
    let family = dekopon_core::SecretDrn::parse_entry("drn:secret:shop/login/*".into()).unwrap();
    let engine = PolicyEngine::new(
        r#"@id("exception")
        forbid(principal, action == Dekopon::Action::"secret.use", resource)
        unless { resource == Dekopon::Secret::"drn:secret:shop/login/staff" };"#,
        &world().with_secrets([family.clone()]),
    )
    .unwrap();
    let policies = engine.secret_use_policies(&family);
    let mut exceptions = policies.iter().filter(|p| p.id == "exception");
    assert!(
        exceptions
            .next()
            .unwrap()
            .flags
            .contains(&crate::SecretUseFlag::AnySecret)
    );
    assert!(exceptions.next().is_none());
}

#[test]
fn an_exact_secret_inherits_prefix_membership_but_never_prefix_equality() {
    for (operator, allowed) in [("in", true), ("==", false)] {
        let engine = PolicyEngine::new(
            &format!(
                r#"@id("api")
                permit(principal, action == Dekopon::Action::"secret.use",
                       resource {operator} Dekopon::Secret::"drn:secret:api");"#
            ),
            &world_with_secret(),
        )
        .unwrap();
        let request = secret_request("direct-caller", session());
        assert_eq!(engine.authorize(request.clone()).allowed, allowed);
        assert_eq!(
            engine
                .preview(&engine.chat_partition().unwrap(), request, &[], None)
                .unwrap(),
            if allowed {
                super::Access::Allowed
            } else {
                super::Access::Denied
            }
        );
        let policies = engine.secret_use_policies(&"drn:secret:api/token".parse().unwrap());
        assert_eq!(
            policies.iter().any(|p| p.id == "api" && p.flags.is_empty()),
            allowed
        );
    }
}

#[test]
fn secret_use_is_a_separate_exact_resource_decision() {
    let engine = PolicyEngine::new(
        &format!(
            r#"@id("secret-use")
               permit(principal == Dekopon::Principal::"cpetersen",
                      action == Dekopon::Action::"{SECRET_USE_ACTION}",
                      resource == Dekopon::Secret::"drn:secret:api/token")
               when {{ context.capability == "cli-probe.upper"
                    && context.provider == "cli-probe"
                    && context.sink == "httpBearer" }};"#
        ),
        &world_with_secret(),
    )
    .expect("secret policy validates");
    let allowed = engine.authorize(secret_request("cpetersen", session()));
    assert!(allowed.allowed, "{allowed:?}");
    assert_eq!(allowed.determining_policy_ids, ["secret-use"]);

    let unknown = PolicyEngine::new(
        r#"@id("names-typo-drn")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:api/typo");"#,
        &world_with_secret(),
    )
    .expect_err("unknown DRN refuses startup");
    assert!(matches!(unknown, PolicyBuildError::UnknownSecret { .. }));
}

fn world_with_memories() -> PolicyWorld {
    world().with_memories(
        ["house", "team"].map(|name| name.parse().unwrap()),
        ["cli-probe.upper".parse().unwrap()],
    )
}

fn memory_request(principal: &str, memory: &str) -> PolicyRequest {
    PolicyRequest {
        target: PolicyTarget::Memory {
            memory: memory.parse().unwrap(),
            capability: "cli-probe.upper".parse().unwrap(),
            effect: EffectKind::ReadOnly,
            risk: RiskLevel::Low,
        },
        ..capability_request(principal, "cli-probe.upper", session())
    }
}

fn memory_permit(resource: &str) -> String {
    format!(
        r#"@id("opens")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::{resource});"#
    )
}

#[test]
fn a_permit_for_one_memory_opens_only_that_memory() {
    let engine =
        PolicyEngine::new(&memory_permit(r#"Memory::"house""#), &world_with_memories()).unwrap();
    let house = engine.authorize(memory_request("cpetersen", "house"));
    assert!(house.allowed, "{house:?}");
    assert_eq!(house.determining_policy_ids, ["opens"]);
    for (principal, memory) in [("cpetersen", "team"), ("direct-caller", "house")] {
        assert!(!engine.authorize(memory_request(principal, memory)).allowed);
    }
}

#[test]
fn a_rule_that_names_an_undeclared_memory_is_refused_in_both_loading_modes() {
    let text = memory_permit(r#"Memory::"hose""#);
    let world = world_with_memories();
    for error in [
        PolicyEngine::new(&text, &world).unwrap_err(),
        PolicyEngine::new_lenient(&text, &world).unwrap_err(),
    ] {
        assert!(
            matches!(
                error,
                PolicyBuildError::UnknownMemory { ref policy, ref memory }
                    if policy == "opens" && memory == "hose"
            ),
            "{error:?}"
        );
    }
}

#[test]
fn a_permit_on_the_provider_opens_no_memory() {
    let engine = PolicyEngine::new(
        &memory_permit(r#"Provider::"cli-probe""#),
        &world_with_memories(),
    )
    .unwrap();
    assert!(
        !engine
            .authorize(memory_request("cpetersen", "house"))
            .allowed
    );
}

#[test]
fn a_memory_rule_for_an_unloaded_capability_is_tolerated_only_when_lenient() {
    let text = memory_permit(r#"Memory::"house""#).replace("cli-probe.upper", "notes.read");
    assert!(PolicyEngine::new(&text, &world_with_memories()).is_err());
    let (_, unresolved) = PolicyEngine::new_lenient(&text, &world_with_memories()).unwrap();
    assert_eq!(unresolved.len(), 1, "{unresolved:?}");
    assert_eq!(unresolved[0].kind, UnresolvedKind::Capability);
}

#[test]
fn world_refusal_names_all_reserved_and_duplicate_capabilities() {
    let error = PolicyWorld::new(
        [],
        [
            "secret.use",
            "cli-probe.reverse",
            "agent.prompt",
            "cli-probe.count",
            "cli-probe.reverse",
            "cli-probe.count",
        ]
        .map(|name| {
            (
                name.parse().expect("valid id"),
                "cli-probe".parse().expect("valid provider"),
            )
        }),
    )
    .expect_err("all conflicts refuse the world");
    let rendered = error.to_string();
    for name in [
        "agent.prompt",
        "secret.use",
        "cli-probe.count",
        "cli-probe.reverse",
    ] {
        assert!(rendered.contains(name), "missing {name}: {rendered}");
    }
    let PolicyBuildError::WorldConflicts {
        reserved,
        duplicates,
    } = error
    else {
        panic!("expected world conflicts");
    };
    assert_eq!(
        reserved,
        ["agent.prompt", "secret.use"].map(|id| id.parse().expect("valid id"))
    );
    assert_eq!(
        duplicates,
        ["cli-probe.count", "cli-probe.reverse"].map(|id| id.parse().expect("valid id"))
    );
}

fn grouped_world() -> PolicyWorld {
    world()
        .with_group_members([
            (
                "cpetersen".parse().expect("principal"),
                "family".parse().expect("group"),
            ),
            (
                "isaac".parse().expect("principal"),
                "family".parse().expect("group"),
            ),
        ])
        .with_read_only(["cli-probe.upper".parse().expect("capability")])
}

#[test]
fn a_group_grant_reaches_its_members_and_no_one_else() {
    let engine = PolicyEngine::new(
        r#"@id("family-upper")
        permit(principal in Dekopon::Group::"family",
               action == Dekopon::Action::"cli-probe.upper",
               resource);"#,
        &grouped_world(),
    )
    .expect("group policy loads");
    for (principal, allowed) in [
        ("cpetersen", true),
        ("isaac", true),
        ("direct-caller", false),
    ] {
        let decision =
            engine.authorize(capability_request(principal, "cli-probe.upper", session()));
        assert_eq!(decision.allowed, allowed, "{principal}");
    }
}

#[test]
fn a_group_nobody_belongs_to_refuses_construction() {
    let error = PolicyEngine::new(
        r#"@id("typo")
        permit(principal in Dekopon::Group::"famly",
               action == Dekopon::Action::"cli-probe.upper",
               resource);"#,
        &grouped_world(),
    )
    .expect_err("an empty group is a typo");
    assert!(matches!(error, PolicyBuildError::UnknownGroup { group, .. } if group == "famly"));
}

#[test]
fn action_group_errors_identify_all_invalid_names_and_members() {
    use super::ActionGroupProblem::{Name, Reserved, Unknown};
    let missing = "other.missing"
        .parse::<dekopon_core::CapabilityId>()
        .unwrap();
    let prompt = AGENT_PROMPT_ACTION
        .parse::<dekopon_core::CapabilityId>()
        .unwrap();
    let world = world().with_action_groups(
        [
            ("tools".into(), Default::default()),
            ("tools:*".into(), Default::default()),
            ("tools:read-only".into(), Default::default()),
            ("tools:web".into(), [prompt.clone(), missing.clone()].into()),
        ]
        .into(),
    );
    let PolicyBuildError::ActionGroups { problems } = PolicyEngine::new("", &world).unwrap_err()
    else {
        panic!("invalid action groups")
    };
    assert_eq!(
        problems,
        [
            Name {
                group: "tools".into()
            },
            Name {
                group: "tools:*".into()
            },
            Name {
                group: "tools:read-only".into()
            },
            Reserved {
                group: "tools:web".into(),
                member: prompt
            },
            Unknown {
                group: "tools:web".into(),
                member: missing
            },
        ]
    );
}

#[test]
fn a_tolerated_action_group_references_only_its_loaded_members() {
    let members = ["cli-probe.upper", "cli-probe.reverse", "other.missing"]
        .map(|name| name.parse().unwrap())
        .into();
    let world = world().with_action_groups([("tools:chosen".into(), members)].into());
    let (engine, unresolved) = PolicyEngine::new_lenient(
        r#"@id("except") forbid(principal, action in Dekopon::Action::"tools:chosen", resource);"#,
        &world,
    )
    .unwrap();
    assert_eq!(
        unresolved,
        [super::UnresolvedName {
            policy: "actionGroups.tools:chosen".into(),
            name: "other.missing".into(),
            kind: UnresolvedKind::Capability,
        }]
    );
    assert_eq!(
        engine
            .referenced_capabilities()
            .map(|capability| capability.as_str())
            .collect::<Vec<_>>(),
        ["cli-probe.reverse", "cli-probe.upper"]
    );
}

#[test]
fn configured_action_groups_limit_permits_and_forbid_exceptions() {
    let members = ["cli-probe.upper".parse().unwrap()].into();
    let world = world().with_action_groups([("tools:chosen".into(), members)].into());
    for policy in [
        r#"@id("only-chosen") permit(principal, action in Dekopon::Action::"tools:chosen", resource);"#,
        r#"@id("all") permit(principal, action in Dekopon::Action::"cli-probe:*", resource);
           @id("except") forbid(principal, action, resource)
           unless { action in Dekopon::Action::"tools:chosen" };"#,
    ] {
        let engine = PolicyEngine::new(policy, &world).unwrap();
        for (command, allowed) in [("cli-probe.upper", true), ("cli-probe.reverse", false)] {
            let decision =
                engine.authorize(capability_request("direct-caller", command, session()));
            assert!(!decision.errors_present);
            assert_eq!(decision.allowed, allowed, "{command} {policy}");
        }
    }
}

#[test]
fn the_read_only_group_holds_reads_and_never_writes() {
    let engine = PolicyEngine::new(
        r#"@id("reads")
        permit(principal == Dekopon::Principal::"cpetersen",
               action in Dekopon::Action::"cli-probe:read-only",
               resource);"#,
        &grouped_world(),
    )
    .expect("read-only group loads");
    let read = engine.authorize(capability_request(
        "cpetersen",
        "cli-probe.upper",
        session(),
    ));
    let write = engine.authorize(capability_request(
        "cpetersen",
        "cli-probe.reverse",
        session(),
    ));
    assert!(read.allowed);
    assert!(!write.allowed);
    assert_eq!(engine.referenced_capabilities().count(), 0);
}

#[test]
fn the_provider_group_holds_every_capability_and_unless_carves_one_out() {
    let engine = PolicyEngine::new(
        r#"@id("all-but-reverse")
        permit(principal in Dekopon::Group::"family",
               action in Dekopon::Action::"cli-probe:*",
               resource)
        unless { action == Dekopon::Action::"cli-probe.reverse" };"#,
        &grouped_world(),
    )
    .expect("provider group loads");
    let upper = engine.authorize(capability_request("isaac", "cli-probe.upper", session()));
    let reverse = engine.authorize(capability_request("isaac", "cli-probe.reverse", session()));
    assert!(upper.allowed);
    assert_eq!(upper.determining_policy_ids, ["all-but-reverse"]);
    assert!(!reverse.allowed);
}

#[test]
fn an_action_group_of_an_unloaded_provider_is_tolerated_only_when_lenient() {
    let policy = r#"@id("absent")
        permit(principal == Dekopon::Principal::"cpetersen",
               action in Dekopon::Action::"absent:read-only",
               resource);"#;
    assert!(matches!(
        PolicyEngine::new(policy, &grouped_world()),
        Err(PolicyBuildError::UnknownAction { .. })
    ));
    let (_, unresolved) =
        PolicyEngine::new_lenient(policy, &grouped_world()).expect("lenient tolerates it");
    assert_eq!(unresolved.len(), 1);
    assert_eq!(unresolved[0].kind, UnresolvedKind::ActionGroup);
}

#[test]
fn the_digest_moves_when_membership_changes() {
    let policy = r#"@id("family-upper")
        permit(principal in Dekopon::Group::"family",
               action == Dekopon::Action::"cli-probe.upper",
               resource);"#;
    let before = PolicyEngine::new(policy, &grouped_world()).expect("loads");
    let after = PolicyEngine::new(
        policy,
        &grouped_world().with_group_members([(
            "direct-caller".parse().expect("principal"),
            "family".parse().expect("group"),
        )]),
    )
    .expect("loads");
    assert_ne!(before.digest(), after.digest());
}

#[test]
fn principal_kind_is_required_and_subjectless_peers_are_services() {
    let kinds = world().with_subjects([
        (
            "drn:slack:channel:team:channel"
                .parse()
                .expect("space subject"),
            "cpetersen".parse().expect("principal"),
        ),
        (
            "drn:slack:user:team:user".parse().expect("person subject"),
            "direct-caller".parse().expect("principal"),
        ),
    ]);
    let policy = PolicyEngine::new(
        r#"@id("kind") permit(principal, action, resource) when { principal.kind == "space" };"#,
        &kinds,
    )
    .expect("kind needs no has guard");
    assert!(
        policy
            .authorize(capability_request(
                "cpetersen",
                "cli-probe.reverse",
                session()
            ))
            .allowed
    );
    assert!(
        !policy
            .authorize(capability_request(
                "direct-caller",
                "cli-probe.reverse",
                session()
            ))
            .allowed
    );
    let service = PolicyEngine::new(
        r#"@id("kind") permit(principal, action, resource) when { principal.kind == "service" };"#,
        &world(),
    )
    .expect("service kind");
    assert!(
        service
            .authorize(capability_request(
                "direct-caller",
                "cli-probe.reverse",
                session()
            ))
            .allowed
    );
}

#[test]
fn moving_a_subject_between_same_kind_principals_changes_only_the_identity_digest() {
    let first = world().with_subjects([(
        "drn:slack:user:team:user".parse().expect("subject"),
        "cpetersen".parse().expect("principal"),
    )]);
    let second = world().with_subjects([(
        "drn:slack:user:team:user".parse().expect("subject"),
        "direct-caller".parse().expect("principal"),
    )]);
    let extra = [
        (
            "drn:slack:user:team:u1".parse().expect("subject"),
            "cpetersen".parse().expect("principal"),
        ),
        (
            "drn:slack:user:team:u2".parse().expect("subject"),
            "direct-caller".parse().expect("principal"),
        ),
    ];
    let first = first.with_subjects(extra.clone());
    let second = second.with_subjects(extra);
    let source = "@id(\"all\") permit(principal, action, resource);";
    assert_eq!(
        PolicyEngine::new(source, &first).expect("policy").digest(),
        PolicyEngine::new(source, &second).expect("policy").digest()
    );
    assert_ne!(first.identity_digest(), second.identity_digest());
}

#[test]
fn identity_digest_binds_each_group_to_its_principal() {
    let first = world().with_group_members([(
        "cpetersen".parse().expect("principal"),
        "direct-caller".parse().expect("group"),
    )]);
    let second = world().with_group_members([(
        "direct-caller".parse().expect("principal"),
        "direct-caller".parse().expect("group"),
    )]);
    assert_ne!(first.identity_digest(), second.identity_digest());
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one family table exercises all action contexts and both author-set passes"
)]
fn every_family_sample_validates_strictly_against_the_schema() {
    use dekopon_core::github::GithubEvent;
    let common = json!({"delivery":"delivery-1","event":"repository","repository":{"id":10,"fullName":"owner/repo"},"actor":{"id":1,"kind":"user"},"authorSet":{"actorLogin":"owner"},"kind":"none"});
    let pr = json!({"baseRef":"main","baseSha":"a".repeat(40),"merged":false,"crossRepository":false,"authorId":1,"authorAssociation":"OWNER","labels":[]});
    let issue = json!({"authorId":1,"authorAssociation":"OWNER","labels":[],"assignees":[],"isPullRequest":false});
    let comment = json!({"id":2,"authorAssociation":"OWNER"});
    let samples = vec![
        (
            "pull_request",
            json!({"kind":"pullRequest","pullRequest":pr,"number":7}),
        ),
        (
            "pull_request_review",
            json!({"kind":"review","pullRequest":pr,"review":comment,"number":7}),
        ),
        (
            "pull_request_review_comment",
            json!({"kind":"reviewComment","pullRequest":pr,"comment":comment,"number":7}),
        ),
        (
            "pull_request_review_thread",
            json!({"kind":"pullRequest","pullRequest":pr,"number":7}),
        ),
        ("issues", json!({"kind":"issue","issue":issue,"number":7})),
        (
            "issue_comment",
            json!({"kind":"issueComment","issue":issue,"comment":comment,"number":7}),
        ),
        (
            "sub_issues",
            json!({"kind":"issue","issue":issue,"number":7}),
        ),
        (
            "issue_dependencies",
            json!({"kind":"issue","issue":issue,"number":7}),
        ),
        (
            "discussion",
            json!({"kind":"discussion","discussion":{"authorAssociation":"OWNER"},"number":7}),
        ),
        (
            "discussion_comment",
            json!({"kind":"discussionComment","discussion":{"authorAssociation":"OWNER"},"comment":comment,"number":7}),
        ),
        (
            "commit_comment",
            json!({"kind":"commitComment","comment":comment}),
        ),
        (
            "push",
            json!({"kind":"push","push":{"ref":"main","refType":"branch","before":"a".repeat(40),"after":"b".repeat(40),"created":false,"deleted":false,"forced":false,"commits":1}}),
        ),
        (
            "create",
            json!({"kind":"ref","gitRef":{"name":"main","refType":"branch"}}),
        ),
        (
            "delete",
            json!({"kind":"ref","gitRef":{"name":"main","refType":"branch"}}),
        ),
        (
            "workflow_dispatch",
            json!({"kind":"ref","gitRef":{"name":"main"}}),
        ),
        (
            "workflow_run",
            json!({"kind":"run","run":{"id":2,"runNumber":1,"attempt":1,"trigger":"push","pullRequests":[7]}}),
        ),
        (
            "workflow_job",
            json!({"kind":"run","run":{"jobId":3,"id":2,"attempt":1}}),
        ),
        (
            "check_run",
            json!({"kind":"check","check":{"id":2,"appId":3,"suiteId":4,"pullRequests":[7]}}),
        ),
        (
            "check_suite",
            json!({"kind":"check","check":{"appId":3,"suiteId":4}}),
        ),
        ("status", json!({"kind":"check","check":{"id":2}})),
        (
            "release",
            json!({"kind":"release","release":{"id":2,"tag":"v1","draft":false,"prerelease":false}}),
        ),
        (
            "deployment",
            json!({"kind":"deployment","deployment":{"id":2}}),
        ),
        (
            "deployment_status",
            json!({"kind":"deployment","deployment":{"id":2}}),
        ),
        (
            "deployment_review",
            json!({"kind":"deployment","deployment":{}}),
        ),
        (
            "deployment_protection_rule",
            json!({"kind":"deployment","deployment":{}}),
        ),
        (
            "code_scanning_alert",
            json!({"kind":"alert","alert":{"number":2}}),
        ),
        (
            "dependabot_alert",
            json!({"kind":"alert","alert":{"number":2,"state":"open","severity":"high","ecosystem":"CONTAINER","package":"example","ghsa":"GHSA-1234"}}),
        ),
        (
            "secret_scanning_alert",
            json!({"kind":"alert","alert":{"number":2}}),
        ),
        (
            "secret_scanning_alert_location",
            json!({"kind":"alert","alert":{"number":2}}),
        ),
        (
            "repository_vulnerability_alert",
            json!({"kind":"alert","alert":{"ghsa":"GHSA-1234"}}),
        ),
        (
            "repository_advisory",
            json!({"kind":"alert","alert":{"ghsa":"GHSA-1234"}}),
        ),
        (
            "label",
            json!({"kind":"label","label":{"id":2,"name":"ready"}}),
        ),
        (
            "milestone",
            json!({"kind":"milestone","milestone":{"id":2,"number":1,"state":"open"}}),
        ),
        (
            "merge_group",
            json!({"kind":"mergeGroup","mergeGroup":{"headSha":"a".repeat(40),"baseSha":"b".repeat(40),"baseRef":"main"}}),
        ),
        (
            "package",
            json!({"kind":"package","package":{"id":2,"ecosystem":"CONTAINER"}}),
        ),
        (
            "registry_package",
            json!({"kind":"package","package":{"id":2,"ecosystem":"CONTAINER"}}),
        ),
        ("member", json!({"kind":"member","member":2})),
    ];
    let common_only = "fork branch_protection_configuration branch_protection_rule custom_property_values deploy_key gollum meta page_build project project_card project_column public repository repository_dispatch repository_import repository_ruleset secret_scanning_scan security_and_analysis star team_add watch";
    let world = world_with_secret();
    for (event, shape) in samples.into_iter().chain(
        common_only
            .split_whitespace()
            .map(|event| (event, json!({"kind":"none"}))),
    ) {
        let mut value = common.clone();
        value["event"] = json!(event);
        value
            .as_object_mut()
            .unwrap()
            .extend(shape.as_object().unwrap().clone());
        let fact = shape.as_object().unwrap().iter().find(|(key,_)|key.as_str()!="kind" && key.as_str()!="number").and_then(|(key,value)| {
            if let Some(record)=value.as_object(){record.iter().next().map(|(field,value)|format!("context.github has {key} && context.github.{key} has {field} && context.github.{key}.{field} == {value}"))}
            else{Some(format!("context.github has {key} && context.github.{key} == {value}"))}
        }).unwrap_or_else(||"context.github.repository.id == 10".to_owned());
        value["action"] = json!("deploy:migrations");
        value["at"] = json!(1790000000);
        value["authorSet"] = json!({"actorLogin":"owner","headRef":"feature","headSha":"a".repeat(40),"headRepository":"owner/fork","draft":false,"state":"open","reviewState":"approved","reviewCommit":"a".repeat(40),"commentCommit":"a".repeat(40),"runStatus":"completed","conclusion":"success","runPath":".github/workflows/test.yml","alertRef":"main","forkRepository":"owner/fork","category":"q-a","answered":true,"environment":"staging","alertState":"open","deploymentRef":"main","deploymentSha":"a".repeat(40),"deploymentState":"success","task":"deploy:migrations"});
        let typed: GithubEvent = serde_json::from_value(value).expect("typed family sample");
        let full = serde_json::to_value(typed).unwrap();
        for stripped in [false, true] {
            let mut github = full.clone();
            if stripped {
                github.as_object_mut().unwrap().remove("authorSet");
            }
            let mut context = session();
            context.github = Some(github);
            let policy = format!(
                r#"@id("family") permit(principal, action, resource) when {{ context has github && context.github.event == "{event}" && {fact} }};"#
            );
            let engine = PolicyEngine::new(&policy, &world).expect("strict policy");
            for request in [
                capability_request("cpetersen", "cli-probe.upper", context.clone()),
                prompt_request("cpetersen", "reviewer", context.clone()),
                secret_request("cpetersen", context.clone()),
            ] {
                assert!(
                    engine
                        .build_request(request.clone(), super::RequestFacts::Absent)
                        .is_ok(),
                    "{event}, stripped={stripped}"
                );
                assert!(
                    engine.authorize(request.clone()).allowed,
                    "{event}, stripped={stripped}"
                );
                let decision =
                    engine.authorize_http(request.clone(), facts(Some(br#"{"text":"preserved"}"#)));
                assert!(decision.allowed, "{event}, HTTP stripped={stripped}");
                let (built, _) = engine
                    .build_request(
                        request,
                        super::RequestFacts::Known(facts(Some(br#"{"text":"preserved"}"#))),
                    )
                    .unwrap();
                let Some(cedar_policy::EvalResult::Record(http)) =
                    built.context().unwrap().get("request")
                else {
                    panic!("HTTP context record")
                };
                let Some(cedar_policy::EvalResult::Record(body)) = http.get("body") else {
                    panic!("HTTP body record")
                };
                assert_eq!(
                    body.get("text"),
                    Some(&cedar_policy::EvalResult::String("preserved".to_owned()))
                );
            }
        }
    }
}

#[test]
fn a_world_lists_what_it_registers() {
    let world = world_with_secret();
    fn names(mut items: Vec<&str>) -> Vec<&str> {
        items.sort_unstable();
        items
    }
    assert_eq!(
        names(world.principals().map(|id| id.as_str()).collect()),
        ["cpetersen", "direct-caller"]
    );
    assert_eq!(
        names(world.providers().map(|id| id.as_str()).collect()),
        ["cli-probe"]
    );
    assert_eq!(
        names(
            world
                .capabilities()
                .map(|(capability, provider)| {
                    assert_eq!(provider.as_str(), "cli-probe");
                    capability.as_str()
                })
                .collect()
        ),
        ["cli-probe.reverse", "cli-probe.upper"]
    );
    assert_eq!(
        world
            .secrets()
            .map(|secret| secret.as_str())
            .collect::<Vec<_>>(),
        ["drn:secret:api/token"]
    );
}

#[test]
fn unresolved_kinds_have_distinct_labels() {
    let labels: std::collections::BTreeSet<_> = [
        UnresolvedKind::Capability,
        UnresolvedKind::Provider,
        UnresolvedKind::ActionGroup,
    ]
    .map(UnresolvedKind::label)
    .into();
    assert_eq!(labels.len(), 3);
    assert!(!labels.contains(""));
    assert!(!labels.contains("xyzzy"));
}

#[test]
fn opaque_body_reasons_have_distinct_labels() {
    let labels: std::collections::BTreeSet<_> = [
        OpaqueBody::Streamed,
        OpaqueBody::MediaType,
        OpaqueBody::TooLarge,
        OpaqueBody::Malformed,
        OpaqueBody::Unrepresentable,
    ]
    .map(OpaqueBody::label)
    .into();
    assert_eq!(labels.len(), 5);
    assert!(!labels.contains(""));
    assert!(!labels.contains("xyzzy"));
}

#[test]
fn a_policy_set_over_the_policy_count_ceiling_is_refused() {
    let policies = "permit(principal, action, resource);\n".repeat(super::MAX_POLICIES + 1);
    let error = PolicyEngine::new(&policies, &world()).expect_err("too many policies");
    assert!(matches!(error, PolicyBuildError::TooManyPolicies { .. }));
}

#[test]
fn a_policy_id_annotation_that_is_empty_or_overlong_is_refused() {
    for id in [String::new(), "a".repeat(super::MAX_POLICY_ID_BYTES + 1)] {
        let error = PolicyEngine::new(
            &format!(r#"@id("{id}") permit(principal, action, resource);"#),
            &world(),
        )
        .expect_err("an unusable policy name");
        assert!(
            matches!(error, PolicyBuildError::InvalidPolicyId { .. }),
            "{} bytes",
            id.len()
        );
    }
}

fn subject_policy(condition: &str) -> String {
    format!(
        "@id(\"subject-fence\")\nforbid(principal, action, resource) when {{ context has subject && {condition} }};"
    )
}

#[test]
fn a_mixed_case_subject_forbid_is_refused_at_load() {
    let error = PolicyEngine::new(
        &subject_policy(r#"context.subject == "drn:slack:user:T045P84S5:U07A1MJHNUX""#),
        &world(),
    )
    .expect_err("a mixed-case DRN never matches the lowercase subject");
    assert!(matches!(
        error,
        PolicyBuildError::NonCanonicalDrn { ref policy, ref value }
            if policy == "subject-fence" && value == "drn:slack:user:T045P84S5:U07A1MJHNUX"
    ));
}

#[test]
fn a_mixed_case_drn_like_pattern_is_refused_at_load() {
    for condition in [
        r#"context.subject like "drn:slack:*:T045P84S5:*""#,
        r#"context.agent like "DRN:slack:*""#,
    ] {
        assert!(
            matches!(
                PolicyEngine::new(&subject_policy(condition), &world()),
                Err(PolicyBuildError::NonCanonicalPattern { ref policy }) if policy == "subject-fence"
            ),
            "{condition}"
        );
    }
}

#[test]
fn a_subject_literal_that_is_not_a_canonical_drn_is_refused_at_load() {
    for (condition, literal) in [
        (
            r#"context.subject == "slack.t045p84s5.u1""#,
            "slack.t045p84s5.u1",
        ),
        (
            r#""slack.t045p84s5.u1" == context.subject"#,
            "slack.t045p84s5.u1",
        ),
        (
            r#"context.subject != "DRN:slack:user:t045p84s5:u1""#,
            "DRN:slack:user:t045p84s5:u1",
        ),
        (
            r#"["drn:slack:user:t045p84s5:u1", "github.owner.repo"].contains(context.subject)"#,
            "github.owner.repo",
        ),
        (
            r#"[context.subject].containsAny(["drn:slack:user:t045p84s5:u1", "slack.t045p84s5.u2"])"#,
            "slack.t045p84s5.u2",
        ),
        (
            r#"[context.subject].containsAll(["drn:github:repo:owner:Repo"])"#,
            "drn:github:repo:owner:Repo",
        ),
    ] {
        assert!(
            matches!(
                PolicyEngine::new(&subject_policy(condition), &world()),
                Err(PolicyBuildError::NonCanonicalDrn { ref value, .. }) if value == literal
            ),
            "{condition}"
        );
    }
}

#[test]
fn canonical_subject_literals_and_patterns_load() {
    for condition in [
        r#"context.subject == "drn:slack:user:t045p84s5:u07a1mjhnux""#,
        r#""drn:github:repo:dekopon-agents:dekopon-agents.github.io" == context.subject"#,
        r#"context.subject like "drn:slack:*:t045p84s5:*""#,
        r#"[context.subject].containsAny(["drn:github:repo:o:r", "drn:tel:number::16034700182"])"#,
    ] {
        PolicyEngine::new(&subject_policy(condition), &world())
            .unwrap_or_else(|error| panic!("{condition}: {error}"));
    }
}

#[test]
fn only_a_permit_naming_a_capability_or_its_group_or_any_action_reaches_it() {
    let named = |policy: &str, world: &PolicyWorld| {
        let engine = PolicyEngine::new(policy, world).expect("policy loads");
        ["cli-probe.upper", "cli-probe.reverse"]
            .map(|capability| engine.names_in_a_permit(&capability.parse().expect("capability")))
    };
    assert_eq!(
        named(
            r#"@id("upper")
            permit(principal == Dekopon::Principal::"cpetersen",
                   action in [Dekopon::Action::"cli-probe.upper"],
                   resource);
            @id("no-reverse")
            forbid(principal, action == Dekopon::Action::"cli-probe.reverse", resource);"#,
            &world(),
        ),
        [true, false]
    );
    assert_eq!(
        named(
            r#"@id("reads")
            permit(principal == Dekopon::Principal::"cpetersen",
                   action in Dekopon::Action::"cli-probe:read-only",
                   resource);"#,
            &grouped_world(),
        ),
        [true, false]
    );
    assert_eq!(
        named(
            r#"@id("anything")
            permit(principal == Dekopon::Principal::"cpetersen", action, resource);"#,
            &world(),
        ),
        [true, true]
    );
}

#[test]
fn only_name_forms_can_match_a_github_subject_pattern() {
    for pattern in [
        "drn:github:repo-id::4*",
        "drn:github:user-id::*",
        "drn:github:repo-id::42",
    ] {
        let text = subject_policy(&format!(r#"context.subject like "{pattern}""#));
        assert!(matches!(
            PolicyEngine::new(&text, &world()),
            Err(PolicyBuildError::IdFormSubject { policy, value })
                if policy == "subject-fence" && value == pattern
        ));
    }
    for condition in [
        r#"context.subject like "drn:slack:*:t045p84s5:*""#,
        r#"context.subject like "drn:github:repo:owner:*""#,
        r#"context.agent like "drn:github:repo-id::4*""#,
    ] {
        PolicyEngine::new(&subject_policy(condition), &world()).expect("valid pattern");
    }
}

#[test]
fn an_id_form_compared_with_context_subject_is_refused_at_load() {
    for condition in [
        r#"context.subject == "drn:github:repo-id::42""#,
        r#"[context.subject].containsAny(["drn:github:user-id::7"])"#,
    ] {
        assert!(
            matches!(
                PolicyEngine::new(&subject_policy(condition), &world()),
                Err(PolicyBuildError::IdFormSubject { .. })
            ),
            "{condition}"
        );
    }
}

#[test]
fn a_mixed_case_secret_uid_is_refused_at_load() {
    let error = PolicyEngine::new(
        r#"@id("mixed-case-secret")
           forbid(principal,
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:API/token");"#,
        &world_with_secret(),
    )
    .expect_err("a non-canonical secret uid would never match");
    assert!(matches!(
        error,
        PolicyBuildError::NonCanonicalSecret { ref secret, .. } if secret == "drn:secret:API/token"
    ));
}

#[test]
fn an_owner_policy_id_with_the_broker_prefix_is_refused() {
    let error = PolicyEngine::new(
        r#"@id("dekopon-broker-default-secret-use")
           forbid(principal, action == Dekopon::Action::"secret.use", resource);"#,
        &world_with_secret(),
    )
    .expect_err("the broker prefix is reserved");
    assert!(matches!(error, PolicyBuildError::ReservedPolicyId { .. }));
}

#[test]
fn the_broker_permit_admits_only_a_default_selection_and_an_owner_forbid_still_refuses_it() {
    let empty = PolicyEngine::new("", &world_with_secret()).expect("an empty set loads");
    let default = empty.authorize(selected_secret_request(
        "cpetersen",
        SecretSelection::Default,
        session(),
    ));
    assert!(default.allowed, "{default:?}");
    assert_eq!(
        default.determining_policy_ids,
        [DEFAULT_SECRET_USE_POLICY_ID]
    );
    assert_eq!(empty.policy_count(), 0);
    for selection in [SecretSelection::Proposed, SecretSelection::Egress] {
        let refused = empty.authorize(selected_secret_request("cpetersen", selection, session()));
        assert!(!refused.allowed, "{selection:?}: {refused:?}");
    }

    let narrowed = PolicyEngine::new(
        r#"@id("narrow-token")
           forbid(principal,
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:api/token")
           unless { context has agent && context.agent == "lange-family" };"#,
        &world_with_secret(),
    )
    .expect("a narrowing forbid loads");
    let refused = narrowed.authorize(selected_secret_request(
        "cpetersen",
        SecretSelection::Default,
        session(),
    ));
    assert!(!refused.allowed, "{refused:?}");
    assert_eq!(refused.determining_policy_ids, ["narrow-token"]);
}

#[test]
fn a_fence_on_default_selections_admits_the_default_and_refuses_other_selections() {
    let fenced = PolicyEngine::new(
        r#"@id("any-secret")
           permit(principal, action == Dekopon::Action::"secret.use", resource);
           @id("defaults-only")
           forbid(principal, action == Dekopon::Action::"secret.use", resource)
           unless { context.selection == "default" };"#,
        &world_with_secret(),
    )
    .expect("the fence loads");
    for (selection, admitted) in [
        (SecretSelection::Default, true),
        (SecretSelection::Proposed, false),
        (SecretSelection::Egress, false),
    ] {
        let decision = fenced.authorize(selected_secret_request("cpetersen", selection, session()));
        assert_eq!(decision.allowed, admitted, "{selection:?}: {decision:?}");
    }
}

#[test]
fn the_policies_on_a_credential_carry_what_each_one_tests() {
    use crate::{SecretUseEffect, SecretUseFlag, SecretUsePolicy};

    let engine = PolicyEngine::new(
        r#"@id("any-in-chat")
           permit(principal, action == Dekopon::Action::"secret.use", resource)
           when { context has transport && context.transport == "chat" };
           @id("named")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:api/token")
           when { context.selection == "proposed" };
           @id("elsewhere")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:api/other");
           @id("capabilities-only")
           permit(principal == Dekopon::Principal::"cpetersen",
                  action == Dekopon::Action::"cli-probe.upper", resource);
           @id("fence")
           forbid(principal, action == Dekopon::Action::"secret.use",
                  resource == Dekopon::Secret::"drn:secret:api/token")
           when { context.agent == "guest" };"#,
        &world_with_secret().with_secrets(["drn:secret:api/other".parse().expect("DRN")]),
    )
    .expect("policies load");
    let policy = |id: &str, effect, flags: &[SecretUseFlag]| SecretUsePolicy {
        id: id.to_owned(),
        effect,
        flags: flags.iter().copied().collect(),
    };
    let permit = SecretUseEffect::Permit;
    assert_eq!(
        engine.secret_use_policies(&"drn:secret:api/token".parse().expect("DRN")),
        [
            policy(
                "any-in-chat",
                permit,
                &[SecretUseFlag::AnySecret, SecretUseFlag::TestsTransport]
            ),
            policy(
                DEFAULT_SECRET_USE_POLICY_ID,
                permit,
                &[SecretUseFlag::AnySecret, SecretUseFlag::TestsSelection]
            ),
            policy("fence", SecretUseEffect::Forbid, &[]),
            policy(
                "named",
                permit,
                &[SecretUseFlag::NamesPrincipal, SecretUseFlag::TestsSelection]
            ),
        ]
    );
}

#[test]
fn an_agent_is_named_by_its_entity_or_by_a_context_comparison() {
    let engine = PolicyEngine::new(
        r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt",
               resource == Dekopon::Agent::"by-entity");
           @id("equal") permit(principal, action, resource)
           when { context.agent == "by-equality" };
           @id("set") permit(principal, action, resource)
           when { ["by-set"].contains(context.agent) };
           @id("like") permit(principal, action, resource)
           when { context.agent like "family-*" };
           @id("transport") permit(principal, action, resource)
           when { context has transport && context.transport == "not-an-agent" };"#,
        &world(),
    )
    .expect("policies load");
    for (agent, named) in [
        ("by-entity", true),
        ("by-equality", true),
        ("by-set", true),
        ("family-kitchen", true),
        ("not-an-agent", false),
        ("ghost", false),
    ] {
        assert_eq!(
            engine.names_agent(&agent.parse().expect("agent")),
            named,
            "{agent}"
        );
    }
}
