use std::{fs, os::unix::fs::PermissionsExt, path::Path};

use super::*;

const ROUTES: &str = "
  /slack/chat/channel/coding:
    id: coding
    agent: reviewer
  /slack/chat/channel/support:
    id: support
    agent: reviewer
";

const POLICY: &str = r#"
@id("prompt")
permit(principal in Dekopon::Group::"people",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"reviewer")
when { context.via == "gateway" && context has transport && context.transport == "chat" };

@id("fetch")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe")
when { context.agent == "reviewer" };
"#;

async fn fixture(routes: &str, policy: &str) -> (CheckedRoutes, AccessSnapshot) {
    configured(
        routes,
        &format!("{POLICY}{policy}"),
        "kind: slackSocketMode, appTokenEnv: EXAMPLE_APP, botTokenEnv: EXAMPLE_BOT",
        r#""drn:slack:*:team:*""#,
        "  alice: {subjects: [drn:slack:user:team:u1], groups: [people]}
  bob: {subjects: [drn:slack:user:team:u2, drn:slack:user:other:u3], groups: [people]}
  help: {subjects: [drn:slack:channel:team:support]}",
    )
    .await
}

async fn configured(
    routes: &str,
    policy: &str,
    transport: &str,
    scopes: &str,
    principals: &str,
) -> (CheckedRoutes, AccessSnapshot) {
    let root = tempfile::tempdir().expect("fixture");
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).expect("private directory");
    let write = |name: &str, bytes: &[u8]| {
        let path = root.path().join(name);
        fs::write(&path, bytes).expect("write fixture");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("private fixture");
        path
    };
    let provider = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/providers/http-probe-provider.wasm");
    write("probe.wasm", &fs::read(provider).expect("HTTP probe"));
    write("policy.cedar", policy.as_bytes());
    let broker = write("broker.yaml", format!(r#"
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: broker.sock
providers: [probe.wasm]
policiesPath: policy.cedar
identities:
  - uid: 501
    principal: gateway
    attestor: {{namespaces: [{scopes}]}}
principals:
{principals}
capabilities:
  http-probe:
    constraints:
      timeoutMs: 30000
      http: {{allowedHosts: [example.test], allowedMethods: [GET], maxRequests: 1, maxRequestBytes: 1024, maxResponseBytes: 1024}}
    capabilities: {{http-probe.fetch: {{}}}}
"#).as_bytes());
    write(
        "catalog.yaml",
        br#"
apiVersion: dekopon.dev/v1alpha1
kind: Agent
metadata: {name: reviewer}
spec: {description: Reviews changes, enabled: true, modelClass: reasoning}
"#,
    );
    let gateway = write("gateway.yaml", format!(r#"
apiVersion: dekopon.dev/gatewayd/v1alpha1
catalogPath: catalog.yaml
broker: {{socketPath: broker.sock, serverUid: 501}}
transports:
  - {{name: chat, {transport}}}
models:
  chat-model: {{kind: openaiCompatible, model: local, endpoint: "http://127.0.0.1:11434/v1", timeoutMs: 120000, classes: [reasoning]}}
routes:
{routes}
"#).as_bytes());
    (
        CheckedRoutes::load(&gateway, None)
            .await
            .expect("gateway routes"),
        dekopon_brokerd::check_access(&broker, None)
            .await
            .expect("broker policy"),
    )
}

fn output(routes: &CheckedRoutes, snapshot: &AccessSnapshot) -> String {
    let mut bytes = Vec::new();
    report(routes, snapshot, &mut bytes).expect("access report");
    String::from_utf8(bytes).expect("text")
}

#[tokio::test]
async fn each_person_and_room_agrees_with_the_broker_session_surface() {
    let (routes, snapshot) = fixture(ROUTES, r#"
@id("room-prompt")
permit(principal == Dekopon::Principal::"help", action == Dekopon::Action::"agent.prompt", resource);
@id("deny-bob")
forbid(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"agent.prompt", resource)
when { context has conversation && context.conversation.id == "coding" };
"#).await;
    let text = output(&routes, &snapshot);
    let peer = &snapshot.peers[&501];
    let mut lines = text.lines();
    assert_eq!(
        lines.next(),
        Some(
            "An answer requires prompt permission and at least one allowed call at run time. Membership is unknown. Each * matches separate places."
        )
    );
    for room in ["coding", "support"] {
        assert_eq!(
            lines.next(),
            Some(format!("/slack/chat/channel/{room} -> reviewer  id={room}").as_str())
        );
        for (user, principal) in [("u1", "alice"), ("u2", "bob")] {
            for kind in [ConversationKind::Channel, ConversationKind::Thread] {
                let subject = Subject::slack_user("team", user).expect("user");
                let claim = Attestation {
                    comment: None,
                    subjects: AttestedSubject::one(subject.clone()).expect("Slack subject"),
                    agent: "reviewer".parse().expect("agent"),
                    scope: Some(ChatScopeClaim {
                        transport: "chat".parse().expect("transport"),
                        kind: ChatTransportKind::Slack,
                        conversation: Conversation {
                            kind,
                            container: Some("team".to_owned()),
                            id: room.to_owned(),
                            thread: Some("1761900000.000100".to_owned()),
                        },
                        level: None,
                        participant: None,
                        github: None,
                        delivery: None,
                        trigger: Trigger::Message,
                    }),
                    invocation: None,
                };
                let surface = snapshot.broker.session_surface(
                    &peer.context,
                    peer.attestor.as_ref(),
                    Some(&claim),
                );
                let (decision, can_ask) = match surface {
                    Err(refusal) => {
                        assert_eq!(refusal.reason, "agent-denied");
                        ("prompt=denied".to_owned(), false)
                    }
                    Ok((tools, ..)) => {
                        let names = tools
                            .iter()
                            .map(|tool| tool.capability.id.as_str())
                            .collect::<Vec<_>>();
                        assert_eq!(
                            names.contains(&"http-probe.fetch"),
                            user == "u1" && room == "coding"
                        );
                        (
                            format!(
                                "prompt=allowed  tools={}",
                                if names.is_empty() {
                                    "none".to_owned()
                                } else {
                                    names.join(", ")
                                }
                            ),
                            !names.is_empty(),
                        )
                    }
                };
                let space = if room == "support" { " space=help" } else { "" };
                assert_eq!(
                    lines.next().expect("person"),
                    format!(
                        "  {kind} team/{room}  {subject} -> {principal} via gateway (uid 501){space}  {decision}"
                    )
                );
                if can_ask {
                    assert_eq!(
                        lines.next(),
                        Some(
                            "    Members who can ask in the same thread may get answers based on each other's messages, replies and attachments."
                        )
                    );
                    assert_eq!(
                        lines.next(),
                        Some("    The speakers' allowed call names must match.")
                    );
                }
            }
        }
    }
    assert_eq!(lines.next(), None);
}

#[tokio::test]
async fn a_thread_fence_a_request_fence_and_a_room_refusal_are_distinct() {
    let (routes, snapshot) = fixture(ROUTES, r#"
@id("thread")
forbid(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"agent.prompt", resource)
unless { context has conversation && context.conversation has thread && context.conversation.thread == "1761900000.000100" };
@id("request")
forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
when { context has request }
unless { context.request.url.path like "/public/*" };
"#).await;
    let text = output(&routes, &snapshot);
    assert!(
        text.contains("prompt=conditional(thread)  tools=none\n  thread team/coding"),
        "{text}"
    );
    assert!(
        text.contains("prompt=allowed  tools=http-probe.fetch (request conditional)"),
        "{text}"
    );
    assert_eq!(
        text.matches("space=help  prompt=denied").count(),
        4,
        "{text}"
    );
}

#[tokio::test]
async fn a_dm_subject_selector_takes_precedence_over_the_fallback() {
    let (routes, snapshot) = fixture(
        "
  /slack/chat/dm/alice:
    id: u1
    agent: reviewer
  /slack/chat/dm:
    agent: reviewer
",
        r#"
@id("dm-thread")
forbid(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"agent.prompt", resource)
unless { context has conversation && context.conversation has thread && context.conversation.thread == "1761900000.000100" };
"#,
    )
    .await;
    let text = output(&routes, &snapshot);
    let (fallback, first) = text
        .split_once("/slack/chat/dm/alice")
        .expect("both routes");
    assert!(
        first.contains("-> alice ") && !first.contains("-> bob "),
        "{text}"
    );
    assert!(
        fallback.contains("-> bob ") && !fallback.contains("-> alice "),
        "{text}"
    );
    assert!(fallback.contains("prompt=conditional(thread)"), "{text}");
    assert!(!text.contains("other:u3"));
}

#[tokio::test]
async fn wildcard_chats_show_space_exceptions_and_thread_limited_tools() {
    let (routes, snapshot) = fixture(
        "
  /slack/chat/channel/zero: {id: c0, agent: reviewer}
  /slack/chat/channel/one:
    id: '1'
    agent: reviewer
  /slack/chat/channel:
    agent: reviewer
",
        r#"
@id("thread-tool")
forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
unless { context has conversation && context.conversation has thread && context.conversation.thread == "1761900000.000100" };
"#,
    ).await;
    let text = output(&routes, &snapshot);
    let (wildcard, _) = text
        .split_once("/slack/chat/channel/one")
        .expect("fallback");
    assert!(
        wildcard.contains("team/*  drn:slack:user:team:u1"),
        "{wildcard}"
    );
    assert!(
        wildcard.contains("http-probe.fetch (conditional on thread)"),
        "{wildcard}"
    );
    assert_eq!(
        wildcard.matches("space=help  prompt=denied").count(),
        4,
        "{wildcard}"
    );
    assert!(!wildcard.contains("request conditional"), "{wildcard}");
}

const FALLBACK: &str = "
  /slack/chat/channel:
    agent: reviewer
";

#[tokio::test]
async fn wildcard_rows_exclude_named_chats_after_route_and_space_checks() {
    let policy = r#"
@id("only-named")
permit(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"http-probe.fetch", resource)
when { context has conversation && (context.conversation.id == "coding" || context.conversation.id == "support") };
"#;
    let (routes, snapshot) = fixture(FALLBACK, policy).await;
    let text = output(&routes, &snapshot);
    let bob = |line: &&str| line.contains("-> bob ");
    let granted = text
        .lines()
        .filter(bob)
        .filter(|line| line.contains("http-probe.fetch"))
        .collect::<Vec<_>>();
    assert_eq!(granted.len(), 2, "{text}");
    assert!(
        granted
            .iter()
            .all(|line| line.contains("team/coding ") && line.ends_with("tools=http-probe.fetch")),
        "{text}"
    );
    assert!(
        text.lines()
            .filter(bob)
            .any(|line| line.contains("team/* ") && line.ends_with("tools=none")),
        "{text}"
    );
    let (routes, snapshot) = fixture(&format!("{ROUTES}{FALLBACK}"), policy).await;
    let text = output(&routes, &snapshot);
    let (rest, _) = text
        .split_once("/slack/chat/channel/coding")
        .expect("fallback");
    assert!(
        !rest.contains("team/coding ") && !rest.contains("team/support "),
        "{text}"
    );
    assert!(
        rest.lines()
            .filter(bob)
            .all(|line| line.ends_with("tools=none")),
        "{text}"
    );
}

#[tokio::test]
async fn a_redundant_conditional_permit_cannot_narrow_a_definite_grant() {
    let (routes, snapshot) = fixture(ROUTES, r#"
@id("also-thread")
permit(principal in Dekopon::Group::"people", action == Dekopon::Action::"http-probe.fetch", resource)
when { context has conversation && context.conversation has thread && context.conversation.thread == "1761900000.000100" };
"#).await;
    let text = output(&routes, &snapshot);
    assert!(
        text.contains("-> alice via gateway (uid 501)  prompt=allowed  tools=http-probe.fetch\n"),
        "{text}"
    );
    assert!(text.contains("-> bob via gateway (uid 501)  prompt=allowed  tools=http-probe.fetch (conditional on thread)\n    Members who can ask in the same thread"), "{text}");
}

#[tokio::test]
async fn http_conditions_keep_both_thread_and_request() {
    let (routes, snapshot) = fixture(ROUTES, r#"
@id("thread-path")
forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
when { context has request }
when { context has conversation && context.conversation has thread && context.conversation.thread == "1761900000.000100" && context.request.url.path == "/private" };
"#).await;
    let text = output(&routes, &snapshot);
    assert!(
        text.contains("tools=http-probe.fetch (HTTP conditional on thread/request)"),
        "{text}"
    );
}

#[tokio::test]
async fn without_storage_group_dm_threads_keep_separate_histories() {
    let (routes, snapshot) = fixture(
        "
  /slack/chat/group: {agent: reviewer, memory: {level: channel}}
  /slack/chat/group/empty: {agent: reviewer, id: g0, memory: {maxTurns: 0}}
",
        "",
    )
    .await;
    let text = output(&routes, &snapshot);
    let (fallback, empty) = text.split_once("/slack/chat/group/empty").unwrap();
    assert!(fallback.contains("in the same thread"), "{text}");
    assert!(
        fallback.contains("The speakers' allowed call names must match."),
        "{text}"
    );
    assert!(!fallback.contains("even when their tools differ"), "{text}");
    assert!(
        empty.contains("No conversation history carries over between turns"),
        "{text}"
    );
}

const GITHUB_ROUTES: &str = "
  /github/chat/channel/widget:
    id: owner.repo
    githubEvents: [issues]
    memory: {mode: oneShot}
    agent: reviewer
";

async fn github(routes: &str, scopes: &str, principals: &str, policy: &str) -> String {
    let (routes, snapshot) = configured(
        routes,
        policy,
        "kind: githubWebhook, bind: '127.0.0.1:9080', secretEnv: EXAMPLE_HOOK",
        scopes,
        principals,
    )
    .await;
    output(&routes, &snapshot)
}

#[tokio::test]
async fn github_requires_both_granted_forms_and_one_resolved_principal() {
    let names = r#""drn:github:repo:owner:*""#;
    let both = r#""drn:github:repo:owner:*", "drn:github:repo-id::42""#;
    let by_name = "  alice: {subjects: [drn:github:repo:owner:repo], groups: [people]}";
    let by_id = "  alice: {subjects: [drn:github:repo-id::42], groups: [people]}";
    let split = format!("{by_name}\n  bob: {{subjects: [drn:github:repo-id::42]}}");
    for (scopes, principals) in [(names, by_name), (both, split.as_str())] {
        let text = github(GITHUB_ROUTES, scopes, principals, POLICY).await;
        assert!(
            !text.contains("prompt=allowed") && !text.contains("http-probe.fetch"),
            "{text}"
        );
    }
    for principals in [by_id, by_name] {
        let text = github(GITHUB_ROUTES, both, principals, POLICY).await;
        assert!(
            text.contains("owner.repo")
                && text.contains("drn:github:repo-id::42")
                && text.contains(
                    "-> alice via gateway (uid 501)  prompt=allowed  tools=http-probe.fetch"
                ),
            "{text}"
        );
    }
}

#[tokio::test]
async fn github_checks_the_selected_event_with_and_without_author_facts() {
    let policy = r#"
@id("issues")
permit(principal, action == Dekopon::Action::"agent.prompt", resource)
when { context has github && context.github.event == "issues" };
@id("pr-or-author")
permit(principal, action == Dekopon::Action::"http-probe.fetch", resource)
when { context has github && (context.github.event == "pull_request" || context.github has authorSet) };
"#;
    let text = github(
        &GITHUB_ROUTES.replace("[issues]", "[issues, pull_request]"),
        r#""drn:github:repo:owner:*", "drn:github:repo-id::42""#,
        "  alice: {subjects: [drn:github:repo-id::42]}",
        policy,
    )
    .await;
    let (issues, pull_request) = text
        .split_once("event=\"pull_request\"")
        .expect("event rows");
    assert!(issues.contains("prompt=allowed  tools=none"), "{text}");
    assert!(pull_request.contains("prompt=denied"), "{text}");
}

#[tokio::test]
async fn a_repository_id_on_a_wildcard_route_needs_a_name_and_skips_named_chats() {
    let fallback = GITHUB_ROUTES.replace("/widget:\n    id: owner.repo", ":");
    let text = github(
        &format!("{GITHUB_ROUTES}{fallback}"),
        r#""drn:github:repo:owner:*", "drn:github:repo-id::42""#,
        "  alice: {subjects: [drn:github:repo-id::42], groups: [people]}",
        POLICY,
    )
    .await;
    let (wildcard, named) = text
        .split_once("/github/chat/channel/widget")
        .expect("two routes");
    assert!(
        named.contains("prompt=allowed  tools=http-probe.fetch"),
        "{text}"
    );
    assert!(!wildcard.contains("owner.repo"), "{text}");
    assert!(
        wildcard.contains("drn:github:repo:owner:* + drn:github:repo-id::42 -> alice"),
        "{text}"
    );
    assert!(
        wildcard.contains("prompt=conditional(repository pairing)  tools=http-probe.fetch"),
        "{text}"
    );
}

#[tokio::test]
async fn literal_chat_sets_and_open_patterns_share_a_wildcard_route() {
    let (routes, snapshot) = fixture(FALLBACK, r#"
@id("named-or-pattern")
permit(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"http-probe.fetch", resource)
when { context has conversation && (["coding","ops"].contains(context.conversation.id)
    || context.conversation.id like "reports" || context.conversation.id like "dev*") };
"#).await;
    let text = output(&routes, &snapshot);
    for id in ["coding", "ops", "reports"] {
        assert!(
            text.lines()
                .any(|line| line.contains(&format!("team/{id} "))
                    && line.contains("-> bob ")
                    && line.ends_with("tools=http-probe.fetch")),
            "{text}"
        );
    }
    assert!(
        text.lines().any(|line| line.contains("team/* ")
            && line.contains("-> bob ")
            && line.ends_with("tools=http-probe.fetch (conditional on chat)")),
        "{text}"
    );
}

#[tokio::test]
async fn a_check_lists_only_its_subject_on_its_fixed_conversation() {
    let (routes, snapshot) = configured(
        "  /local/chat/dm: {agent: reviewer}\n",
        POLICY,
        "kind: checkWebhook, bind: '127.0.0.1:9091', secretEnv: EXAMPLE_HOOK, \
         subject: 'drn:tel:number::15550100000'",
        r#""drn:tel:*:*:*""#,
        "  alice: {subjects: [drn:tel:number::15550100000], groups: [people]}
  bob: {subjects: [drn:tel:number::15550100001], groups: [people]}",
    )
    .await;
    let text = output(&routes, &snapshot);
    let rows = text
        .lines()
        .filter(|line| line.starts_with("  "))
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            "  directMessage -/check  drn:tel:number::15550100000 -> alice via gateway (uid 501)  \
          prompt=allowed  tools=http-probe.fetch",
            "    Only the sender can get answers based on this DM's history."
        ],
        "{text}"
    );
}

#[tokio::test]
async fn check_reports_all_bedrock_login_gaps_without_opening_keys() {
    let root = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| {
        let path = root.path().join(name);
        fs::write(&path, text).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    };
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    write(
        "catalog.yaml",
        include_str!("../../../../examples/native-readonly/catalog.yaml"),
    );
    let example = include_str!("../../../../examples/standalone-gateways/bedrock.yaml");
    let gateway = write("gateway.yaml", example);
    let broker = write(
        "broker.yaml",
        r#"
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: broker.sock
providers: [probe.wasm]
policiesPath: policy.cedar
secretMapPath: map.yaml
identities:
  - uid: 501
    principal: dekopon-gatewayd
    attestor: {namespaces: ["drn:fauxlack:*:acme:*"]}
principals:
  alice: {subjects: [drn:fauxlack:user:acme:ualice]}
capabilities:
  http-probe:
    constraints:
      timeoutMs: 30000
      http: {allowedHosts: [example.com], allowedMethods: [GET], maxRequests: 1, maxRequestBytes: 1024, maxResponseBytes: 1024}
    capabilities: {http-probe.fetch: {}}
"#,
    );
    write(
        "policy.cedar",
        r#"@id("allow-prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);"#,
    );
    let provider = dekopon_test_support::provider_fixture("http-probe-provider.wasm");
    let probe = root.path().join("probe.wasm");
    fs::copy(provider, &probe).unwrap();
    fs::set_permissions(probe, fs::Permissions::from_mode(0o600)).unwrap();
    let entry = example
        .lines()
        .skip(1)
        .map_while(|line| line.strip_prefix("# "))
        .collect::<Vec<_>>()
        .join("\n");
    let map = format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: example\nsecrets:\n{entry}
- drn: drn:secret:example/plain
  source: {{kind: secureFile, path: /run/keys/plain}}
  destinations: [example.com]
  bindings:
    - id: plain
      capabilities: [http-probe.fetch]
      sink: httpBearer
      allowedHosts: [example.com]
      allowedMethods: [GET]
      allowedPaths: [{{match: exact, path: /items}}]
"
    );
    write("map.yaml", &map);
    let args = CheckArgs {
        gateway,
        broker,
        catalog: None,
    };
    check(&args).await.unwrap();
    write(
        "map.yaml",
        &map.replace("/run/keys/api.pem", "{{ .keyPath }}"),
    );
    check(&args).await.unwrap();
    let more = example.replace(
        "routes:",
        r#"  missing: {kind: bedrock, region: us-east-1, model: demo, login: drn:secret:example/missing, timeoutMs: 5000}
  plain: {kind: bedrock, region: us-east-1, model: demo, login: drn:secret:example/plain, timeoutMs: 5000}
routes:"#,
    );
    write("gateway.yaml", &more);
    write(
        "map.yaml",
        &map.replace("us-east-1", "us-west-2")
            .replace("agents: [starter]", "agents: [another]")
            .replace("v1%3A0", "v1%3A1"),
    );
    let conflicts = async || {
        let AccessError::Broker(dekopon_brokerd::BrokerdError::Secrets(
            dekopon_brokerd::SecretMapError::Validation { problems },
        )) = check(&args).await.unwrap_err()
        else {
            panic!("expected login errors")
        };
        problems
    };
    let gaps = [("missing", "login"), ("plain", "roleArn")];
    let problems = conflicts().await;
    assert_eq!(problems.len(), 6, "{problems:?}");
    let expect_gap = |problems: &[String], (name, field): (&str, &str)| {
        assert!(
            problems
                .iter()
                .any(|issue| issue.starts_with(name) && issue.contains(field)),
            "{problems:?}"
        );
    };
    for gap in gaps {
        expect_gap(&problems, gap);
    }
    for field in ["agents", "destinations", "region", "paths"] {
        expect_gap(&problems, ("bedrock", field));
    }
    let mut invalid: serde_json::Value = serde_yaml::from_str(&map).unwrap();
    let source = &mut invalid["secrets"][0]["source"];
    source["exchange"]
        .as_object_mut()
        .unwrap()
        .remove("roleArn")
        .unwrap();
    write("map.yaml", &invalid.to_string());
    let AccessError::Broker(dekopon_brokerd::BrokerdError::Secrets(
        dekopon_brokerd::SecretMapError::SignedJwtValidation {
            problems,
            jwt_problems,
        },
    )) = check(&args).await.unwrap_err()
    else {
        panic!("expected missing role and login errors")
    };
    assert_eq!(jwt_problems.len(), 1);
    invalid["secrets"][0]["source"]
        .as_object_mut()
        .unwrap()
        .remove("exchange")
        .unwrap();
    write("map.yaml", &invalid.to_string());
    for problems in [problems, conflicts().await] {
        for gap in gaps.into_iter().chain([("bedrock", "roleArn")]) {
            expect_gap(&problems, gap);
        }
    }
}
