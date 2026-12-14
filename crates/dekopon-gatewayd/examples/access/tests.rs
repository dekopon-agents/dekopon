use std::{fs, os::unix::fs::PermissionsExt, path::Path};

use super::*;

const ROUTES: &str = "
  - transport: chat
    conversation: {kind: [channel], container: team, ids: [coding]}
    agent: reviewer
  - transport: chat
    conversation: {kind: [channel], container: team, ids: [support]}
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
    write("policy.cedar", format!("{POLICY}{policy}").as_bytes());
    let broker = write("broker.yaml", br#"
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: broker.sock
providers: [probe.wasm]
policiesPath: policy.cedar
identities:
  - uid: 501
    principal: gateway
    attestor: {namespaces: ["drn:slack:*:team:*"]}
principals:
  alice: {subjects: [drn:slack:user:team:u1], groups: [people]}
  bob: {subjects: [drn:slack:user:team:u2, drn:slack:user:other:u3], groups: [people]}
  help: {subjects: [drn:slack:channel:team:support]}
capabilities:
  http-probe:
    constraints:
      timeoutMs: 30000
      http: {allowedHosts: [example.test], allowedMethods: [GET], maxRequests: 1, maxRequestBytes: 1024, maxResponseBytes: 1024}
    capabilities: {http-probe.fetch: {}}
"#);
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
  - {{name: chat, kind: slackSocketMode, appTokenEnv: EXAMPLE_APP, botTokenEnv: EXAMPLE_BOT}}
models:
  - {{name: chat-model, kind: openaiCompatible, model: local, endpoint: "http://127.0.0.1:11434/v1", timeoutMs: 120000, classes: [reasoning]}}
routes:
{routes}
"#).as_bytes());
    (
        CheckedRoutes::load(&gateway, None)
            .await
            .expect("gateway routes"),
        dekopon_brokerd::check_access(&broker)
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
    for (index, room) in ["coding", "support"].into_iter().enumerate() {
        assert_eq!(
            lines.next(),
            Some(
                format!("routes[{index}] chat -> reviewer  kind=channel container=team ids={room}")
                    .as_str()
            )
        );
        for (user, principal) in [("u1", "alice"), ("u2", "bob")] {
            for kind in [ConversationKind::Channel, ConversationKind::Thread] {
                let subject = Subject::slack_user("team", user).expect("user");
                let claim = Attestation {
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
                let decision = match surface {
                    Err(refusal) => {
                        assert_eq!(refusal.reason, "agent-denied");
                        "prompt=denied".to_owned()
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
                        format!(
                            "prompt=allowed  tools={}",
                            if names.is_empty() {
                                "none".to_owned()
                            } else {
                                names.join(", ")
                            }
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
        text.contains("prompt=conditional(thread)  tools=none"),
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
  - transport: chat
    conversation: {kind: [directMessage]}
    subjects: [drn:slack:user:team:u1]
    agent: reviewer
  - transport: chat
    conversation: {kind: [directMessage]}
    agent: reviewer
",
        "",
    )
    .await;
    let text = output(&routes, &snapshot);
    let (first, fallback) = text.split_once("routes[1]").expect("both routes");
    assert!(
        first.contains("-> alice ") && !first.contains("-> bob "),
        "{text}"
    );
    assert!(
        fallback.contains("-> bob ") && !fallback.contains("-> alice "),
        "{text}"
    );
    assert!(!text.contains("other:u3"));
}

#[tokio::test]
async fn wildcard_chats_show_space_exceptions_and_thread_limited_tools() {
    let (routes, snapshot) = fixture(
        "
  - transport: chat
    conversation: {kind: [channel], ids: [c0, '1']}
    agent: reviewer
  - transport: chat
    conversation: {kind: [channel]}
    agent: reviewer
",
        r#"
@id("thread-tool")
forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
unless { context has conversation && context.conversation has thread && context.conversation.thread == "1761900000.000100" };
"#,
    ).await;
    let text = output(&routes, &snapshot);
    let (_, wildcard) = text.split_once("routes[1]").expect("fallback");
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
