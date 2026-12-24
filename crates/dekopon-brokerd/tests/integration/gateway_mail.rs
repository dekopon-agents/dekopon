#![allow(clippy::unwrap_used)]

use dekopon_broker::{PolicyEngine, PolicyWorld};
use dekopon_broker_protocol::ConversationKind;
use dekopon_capability::EffectKind;
use dekopon_core::{RiskLevel, SecretSinkKind};
use dekopon_policy::{
    HttpRequestFacts, PolicyContext, PolicyConversation, PolicyRequest, PolicyTarget, RequestBody,
    SecretSelection,
};

const CAPABILITIES: [&str; 5] = [
    "mail.list",
    "mail.read",
    "mail.who",
    "mail.send",
    "mail.send-across",
];
const SECRET: &str = "drn:secret:control/assertion";

fn engine() -> PolicyEngine {
    let world = PolicyWorld::new(
        ["alice", "bob"].map(|name| name.parse().unwrap()),
        CAPABILITIES.map(|name| (name.parse().unwrap(), "mail".parse().unwrap())),
    )
    .unwrap()
    .with_secrets([SECRET.parse().unwrap()]);
    PolicyEngine::new(
        include_str!("../../../../examples/providers/gateway-control/mail.cedar"),
        &world,
    )
    .unwrap()
}

fn conversation(kind: ConversationKind) -> PolicyConversation {
    PolicyConversation {
        kind: kind.to_string(),
        container: Some("t0123abc".to_owned()),
        id: "c0123abc".to_owned(),
        thread: None,
    }
}

fn request(principal: &str, agent: &str, target: PolicyTarget) -> PolicyRequest {
    PolicyRequest {
        principal: principal.parse().unwrap(),
        target,
        context: PolicyContext {
            via: Some("dekopon-gatewayd".to_owned()),
            agent: Some(agent.to_owned()),
            conversation: Some(conversation(ConversationKind::DirectMessage)),
            ..PolicyContext::default()
        },
    }
}

fn capability(name: &str) -> PolicyTarget {
    PolicyTarget::Capability {
        capability: name.parse().unwrap(),
        provider: "mail".parse().unwrap(),
        effect: EffectKind::ExternalWrite,
        risk: RiskLevel::Medium,
    }
}

#[test]
fn the_example_policy_lets_the_named_pair_write_and_no_other_recipient_or_sender() {
    let engine = engine();
    let send = |(principal, agent): (&str, &str), name: &str, path: &str| {
        let asked = || request(principal, agent, capability(name));
        engine.authorize(asked()).allowed
            && engine
                .authorize_http(
                    asked(),
                    HttpRequestFacts {
                        method: "POST".to_owned(),
                        host: "gateway.example".to_owned(),
                        path: path.to_owned(),
                        query: String::new(),
                        headers: Vec::new(),
                        body: RequestBody::Buffered(br#"{"text":"hello"}"#.to_vec()),
                        content_type: Some("application/json".to_owned()),
                    },
                )
                .allowed
    };
    let planner = ("alice", "planner");
    assert!(send(planner, "mail.send", "/v1/mail/send/reviewer"));
    assert!(send(
        planner,
        "mail.send-across",
        "/v1/mail/send-across/reviewer@bob"
    ));
    for (sender, name, path) in [
        (planner, "mail.send", "/v1/mail/send/writer"),
        (planner, "mail.send", "/v1/mail/send/%72eviewer"),
        (
            planner,
            "mail.send-across",
            "/v1/mail/send-across/reviewer@carol",
        ),
        (("alice", "reviewer"), "mail.send", "/v1/mail/send/reviewer"),
        (("bob", "planner"), "mail.send", "/v1/mail/send/reviewer"),
    ] {
        assert!(!send(sender, name, path), "{sender:?} {path}");
    }
}

#[test]
fn the_example_policy_signs_mail_for_the_agents_that_may_read_it() {
    let engine = engine();
    let signs = |agent: &str, name: &str| {
        let target = PolicyTarget::SecretUse {
            secret: SECRET.parse().unwrap(),
            capability: name.parse().unwrap(),
            provider: "mail".parse().unwrap(),
            sink: SecretSinkKind::HttpBearer,
            selection: SecretSelection::Proposed,
        };
        engine.authorize(request("alice", agent, target)).allowed
    };
    for agent in ["planner", "reviewer"] {
        for name in ["mail.list", "mail.read", "mail.who"] {
            assert!(
                engine
                    .authorize(request("alice", agent, capability(name)))
                    .allowed
            );
        }
        assert!(CAPABILITIES.iter().all(|name| signs(agent, name)));
    }
    assert!(!signs("writer", "mail.read"));
}

#[test]
fn the_example_policy_lets_mail_be_read_in_a_direct_message_only() {
    let engine = engine();
    for kind in ConversationKind::ALL {
        for name in ["mail.list", "mail.read", "mail.who"] {
            let mut asked = request("alice", "planner", capability(name));
            asked.context.conversation = Some(conversation(kind));
            assert_eq!(
                engine.authorize(asked).allowed,
                kind == ConversationKind::DirectMessage,
                "{name} in {kind}"
            );
        }
    }
}
