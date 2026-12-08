#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use std::sync::Arc;

use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, ChatScopeClaim, ChatTransportKind,
    Conversation, ConversationKind, IdentityDirectory, InMemoryAuditLog, PolicyEngine, PolicyWorld,
};
use dekopon_capability::InvocationOutcome;
use dekopon_core::{Actor, AgentId, Subject, TransportId};
use serde_json::json;

#[path = "../common/broker.rs"]
mod broker_support;
use broker_support::{capability, configured_broker, principal, provider, request};

const SLACK_SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";

const POLICIES: &str = r#"
@id("attested-reverse")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.reverse",
       resource == Dekopon::Provider::"cli-probe")
when { context.via == "gateway"
    && context.agent == "some-agent" };

@id("prompt-gate")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"some-agent")
when { context.via == "gateway" };
"#;

fn agent(name: &str) -> AgentId {
    name.parse().expect("valid agent fixture")
}

fn subject() -> Subject {
    SLACK_SUBJECT.parse().expect("canonical subject fixture")
}

fn policy_engine() -> PolicyEngine {
    let world = PolicyWorld::new(
        [principal("cpetersen"), principal("gateway")],
        [(capability("cli-probe.reverse"), provider())],
    )
    .expect("the workflow world builds");
    PolicyEngine::new(POLICIES, &world).expect("the workflow policy set validates")
}

async fn broker() -> Broker {
    configured_broker(
        policy_engine(),
        IdentityDirectory::new([(subject(), principal("cpetersen"))]).expect("directory"),
        Arc::new(InMemoryAuditLog::new(8).expect("audit")),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_agent_prompt_gate_is_a_separate_grant() {
    let broker = broker().await;
    let gateway = AuthenticatedContext::new(
        principal("gateway"),
        Actor::Service {
            principal: principal("gateway"),
        },
    )
    .expect("gateway context binds");
    let grant = AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
    };

    assert!(
        broker
            .capability_surface(
                &gateway,
                Some(&grant),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
                    agent("some-agent")
                )),
            )
            .is_some(),
        "the permitted agent may be driven"
    );
    let chat = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
        agent("some-agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack".parse::<TransportId>().expect("transport"),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            delivery: None,
            trigger: dekopon_broker::Trigger::Message,
        },
    );
    let (capabilities, words, help, memory) = broker
        .capability_surface(&gateway, Some(&grant), Some(&chat))
        .expect("legacy subject-only attestor remains compatible with chat operations");
    assert!(!capabilities.is_empty());
    assert_eq!(words, ["probe"]);
    assert!(help.contains_key("probe"));
    assert!(
        memory.is_none(),
        "subject-only attestation grants no storage scope"
    );

    let ordinary = request(98, "cli-probe.reverse");
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let captured = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut bytes).unwrap();
        bytes
    });
    let ordinary_result = broker
        .invoke(
            &gateway,
            Some(&grant),
            Some(&chat.bound_to(ordinary.id.clone())),
            ordinary,
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
        )
        .await
        .expect("ordinary subject-only chat executes through the upgraded chat operation");
    assert!(!captured.join().unwrap().is_empty());
    assert_eq!(ordinary_result.result.outcome, InvocationOutcome::Succeeded);

    assert!(
        broker
            .capability_surface(
                &gateway,
                Some(&grant),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
                    agent("other-agent")
                )),
            )
            .is_none(),
        "an agent no policy names is refused exactly like an unhonored attestation"
    );

    let proposal = request(99, "cli-probe.reverse");
    let refused = broker
        .invoke(
            &gateway,
            Some(&grant),
            Some(
                &Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
                    agent("other-agent"),
                )
                .bound_to(proposal.id.clone()),
            ),
            proposal,
            Default::default(),
        )
        .await
        .expect("a refused agent is still an accounted decision");
    assert_eq!(refused.result.outcome, InvocationOutcome::Denied);
    assert_eq!(refused.result.error.as_deref(), Some("agent-denied"));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attestor_without_namespaces_speaks_for_exactly_the_mapped_subjects() {
    let broker = broker().await;
    let gateway = AuthenticatedContext::new(
        principal("gateway"),
        Actor::Service {
            principal: principal("gateway"),
        },
    )
    .expect("gateway context binds");
    let grant = AttestorGrant { namespaces: None };
    assert!(
        broker
            .capability_surface(
                &gateway,
                Some(&grant),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
                    agent("some-agent")
                )),
            )
            .is_some()
    );
    assert!(
        broker
            .capability_surface(
                &gateway,
                Some(&grant),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(
                        "drn:slack:user:t0123abc:uother".parse().expect("subject")
                    )
                    .expect("subject"),
                    agent("some-agent"),
                )),
            )
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_the_senders_service_cannot_produce_is_refused() {
    let broker = broker().await;
    let gateway = AuthenticatedContext::new(
        principal("gateway"),
        Actor::Service {
            principal: principal("gateway"),
        },
    )
    .expect("gateway context binds");
    let discord_claim_for_a_slack_sender = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
        agent("some-agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "elote-logs".parse::<TransportId>().expect("transport"),
            kind: ChatTransportKind::Discord,
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: None,
                id: "1338356895504793623".to_owned(),
                thread: None,
            },
            delivery: None,
            trigger: dekopon_broker::Trigger::Message,
        },
    );
    assert!(
        broker
            .capability_surface(
                &gateway,
                Some(&AttestorGrant { namespaces: None }),
                Some(&discord_claim_for_a_slack_sender),
            )
            .is_none()
    );
}

async fn space_broker(
    space_prompt: &str,
    space_capability: &str,
) -> (Broker, Arc<InMemoryAuditLog>) {
    let mappings = [
        (SLACK_SUBJECT, "asker"),
        ("drn:discord:user::123", "asker"),
        ("drn:slack:channel:t0123abc:c0123abc", "space"),
        ("drn:slack:channel:t0123abc:g0123abc", "space"),
        ("drn:discord:channel:999:456", "space"),
    ]
    .map(|(subject, name)| (subject.parse().expect("subject"), principal(name)));
    let world = PolicyWorld::new(
        [principal("asker"), principal("space"), principal("gateway")],
        [(capability("cli-probe.reverse"), provider())],
    )
    .expect("world")
    .with_subjects(mappings.clone());
    let policy = format!(
        r#"
        @id("asker") permit(principal == Dekopon::Principal::"asker", action, resource);
        {space_prompt}
        {space_capability}
    "#
    );
    let audit = Arc::new(InMemoryAuditLog::new(64).expect("audit"));
    let broker = configured_broker(
        PolicyEngine::new(&policy, &world).expect("policy"),
        IdentityDirectory::new(mappings).expect("directory"),
        Arc::clone(&audit),
    )
    .await;
    (broker, audit)
}

fn channel_claim(
    kind: ChatTransportKind,
    conversation_kind: ConversationKind,
    id: &str,
    trigger: dekopon_broker::Trigger,
) -> Attestation {
    let (subject, container, thread) = match kind {
        ChatTransportKind::Slack => (
            subject(),
            Some("t0123abc".to_owned()),
            Some("1712345678.000100".to_owned()),
        ),
        ChatTransportKind::Discord => (
            "drn:discord:user::123".parse().expect("subject"),
            (conversation_kind != ConversationKind::DirectMessage).then(|| "999".to_owned()),
            (conversation_kind == ConversationKind::Thread).then(|| "789".to_owned()),
        ),
        ChatTransportKind::Fauxlack
        | ChatTransportKind::Telegram
        | ChatTransportKind::Whatsapp
        | ChatTransportKind::Github
        | ChatTransportKind::Local => panic!("table only covers Slack and Discord"),
    };
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject).expect("one-form subject"),
        agent("some-agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "chat".parse().expect("transport"),
            kind,
            conversation: Conversation {
                kind: conversation_kind,
                container,
                id: id.to_owned(),
                thread,
            },
            trigger,
            delivery: None,
        },
    )
}

fn gateway() -> AuthenticatedContext {
    AuthenticatedContext::new(
        principal("gateway"),
        Actor::Service {
            principal: principal("gateway"),
        },
    )
    .expect("gateway")
}

const SPACE_PROMPT: &str = r#"@id("space-prompt") permit(principal == Dekopon::Principal::"space", action == Dekopon::Action::"agent.prompt", resource);"#;

#[tokio::test(flavor = "multi_thread")]
async fn mapped_channels_and_their_threads_require_both_principals_and_list_the_intersection() {
    let (broker, _) = space_broker(SPACE_PROMPT, "").await;
    for (index, (kind, conversation_kind, id, denied)) in [
        (
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            "c0123abc",
            true,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::Thread,
            "c0123abc",
            true,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            "cother",
            false,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::DirectMessage,
            "d0123abc",
            false,
        ),
        (
            ChatTransportKind::Discord,
            ConversationKind::Channel,
            "456",
            true,
        ),
        (
            ChatTransportKind::Discord,
            ConversationKind::Thread,
            "456",
            true,
        ),
        (
            ChatTransportKind::Discord,
            ConversationKind::Channel,
            "457",
            false,
        ),
        (
            ChatTransportKind::Discord,
            ConversationKind::DirectMessage,
            "123",
            false,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::Thread,
            "g0123abc",
            true,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::Thread,
            "gother",
            false,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::GroupDirectMessage,
            "g0123abc",
            true,
        ),
        (
            ChatTransportKind::Slack,
            ConversationKind::GroupDirectMessage,
            "gother",
            false,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let claim = channel_claim(
            kind,
            conversation_kind,
            id,
            dekopon_broker::Trigger::Message,
        );
        let grant = AttestorGrant { namespaces: None };
        let (context, refusal) = broker.resolve_context(&gateway(), Some(&grant), &claim);
        assert!(refusal.is_none());
        let decision =
            broker.authorize_invocation(&context, &request(index, "cli-probe.reverse").capability);
        if denied {
            assert_eq!(
                decision.err().expect("space denial").reason,
                "policy-denied"
            );
        } else {
            assert!(decision.is_ok());
        }
        let surface = broker
            .capability_surface(&gateway(), Some(&grant), Some(&claim))
            .expect("session allowed");
        assert_eq!(surface.0.is_empty(), denied);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_space_must_allow_the_session_gate() {
    let (broker, audit) = space_broker("", "").await;
    let grant = AttestorGrant { namespaces: None };
    let claim = channel_claim(
        ChatTransportKind::Slack,
        ConversationKind::Channel,
        "c0123abc",
        dekopon_broker::Trigger::Message,
    );
    let refusal = match broker.session_surface(&gateway(), Some(&grant), Some(&claim)) {
        Ok(_) => panic!("space must refuse the session"),
        Err(refusal) => refusal,
    };
    assert_eq!(refusal.reason, "agent-denied");
    assert_eq!(
        refusal.session,
        dekopon_broker_protocol::SessionRefusal::Other
    );
    let proposal = request(300, "cli-probe.reverse");
    let result = broker
        .invoke(
            &gateway(),
            Some(&grant),
            Some(&claim.bound_to(proposal.id.clone())),
            proposal,
            Default::default(),
        )
        .await
        .expect("accounted refusal");
    assert_eq!(
        result.result.error.as_deref(),
        Some("chat-attestation-denied")
    );
    assert!(audit.records().iter().any(|event| matches!(event, dekopon_broker::AuditEvent::Decision { reason: Some(reason), .. } if reason == "agent-denied")));
    let dm = channel_claim(
        ChatTransportKind::Slack,
        ConversationKind::DirectMessage,
        "d0123abc",
        dekopon_broker::Trigger::Message,
    );
    assert!(
        broker
            .session_surface(&gateway(), Some(&grant), Some(&dm))
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_space_can_distinguish_a_persons_message_from_a_wake() {
    let grant = AttestorGrant { namespaces: None };
    let (broker, _) = space_broker(SPACE_PROMPT, r#"@id("person-turn") permit(principal == Dekopon::Principal::"space", action == Dekopon::Action::"cli-probe.reverse", resource) when { context has startedBy && context.startedBy == "person" };"#).await;
    for (trigger, allowed) in [
        (dekopon_broker::Trigger::Message, true),
        (dekopon_broker::Trigger::Wake, false),
    ] {
        let claim = channel_claim(
            ChatTransportKind::Slack,
            ConversationKind::Channel,
            "c0123abc",
            trigger,
        );
        let (context, refusal) = broker.resolve_context(&gateway(), Some(&grant), &claim);
        assert!(refusal.is_none());
        assert_eq!(
            broker
                .authorize_invocation(&context, &capability("cli-probe.reverse"))
                .is_ok(),
            allowed
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn allowed_space_decisions_commit_to_the_invocation_input() {
    let (broker, audit) = space_broker(SPACE_PROMPT,
        r#"@id("space-capability") permit(principal == Dekopon::Principal::"space", action == Dekopon::Action::"cli-probe.reverse", resource);"#).await;
    let grant = AttestorGrant { namespaces: None };
    let claim = channel_claim(
        ChatTransportKind::Slack,
        ConversationKind::Channel,
        "c0123abc",
        dekopon_broker::Trigger::Message,
    );
    for text in ["first", "second"] {
        let mut proposal = request(400, "cli-probe.reverse");
        proposal.input = json!({"text": text});
        broker
            .invoke(
                &gateway(),
                Some(&grant),
                Some(&claim.bound_to(proposal.id.clone())),
                proposal,
                Default::default(),
            )
            .await
            .expect("accounted invocation");
    }
    let digests = audit
        .records()
        .into_iter()
        .filter_map(|event| match event {
            dekopon_broker::AuditEvent::Decision {
                allowed: true,
                decision_digest,
                ..
            } => Some(decision_digest),
            dekopon_broker::AuditEvent::Decision { allowed: false, .. }
            | dekopon_broker::AuditEvent::Execution { .. } => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(digests.len(), 2);
    assert_ne!(digests[0], digests[1]);
}

#[path = "../common/github.rs"]
mod github;

#[tokio::test]
async fn a_permit_on_an_author_set_fact_never_allows() {
    for (policies, expected) in [
        (
            r#"@id("allow") permit(principal,action == Dekopon::Action::"cli-probe.reverse",resource) when { context has github && context.github has authorSet && context.github.authorSet has headRef && context.github.authorSet.headRef == "x" };"#,
            false,
        ),
        (
            r#"@id("allow") permit(principal,action == Dekopon::Action::"cli-probe.reverse",resource); @id("deny") forbid(principal,action == Dekopon::Action::"cli-probe.reverse",resource) when { context has github && context.github has authorSet && context.github.authorSet has headRef && context.github.authorSet.headRef == "x" };"#,
            false,
        ),
        (
            r#"@id("allow") permit(principal,action == Dekopon::Action::"cli-probe.reverse",resource); @id("deny") forbid(principal,action == Dekopon::Action::"cli-probe.reverse",resource) when { context has github && context.github has authorSet && context.github.authorSet has headRef && context.github.authorSet.headRef == "other" };"#,
            true,
        ),
        (
            r#"@id("allow") permit(principal,action == Dekopon::Action::"cli-probe.reverse",resource); @id("deny") forbid(principal,action == Dekopon::Action::"cli-probe.reverse",resource) unless { context has github && context.github has authorSet && context.github.authorSet has headRef && context.github.authorSet.headRef == "x" };"#,
            false,
        ),
    ] {
        let (broker, _) = github::broker(policies).await;
        let (context, refusal) = broker.resolve_context(
            &github::gateway(),
            Some(&AttestorGrant { namespaces: None }),
            &github::claim(vec![github::event("pull_request", "delivery-1")]),
        );
        assert!(refusal.is_none());
        assert_eq!(
            broker
                .authorize_invocation(&context, &capability("cli-probe.reverse"))
                .is_ok(),
            expected
        );
    }
}

#[tokio::test]
async fn a_coalesced_turn_is_allowed_only_if_every_event_is() {
    let (broker,_) = github::broker(r#"@id("allow") permit(principal,action == Dekopon::Action::"cli-probe.reverse",resource) when { context has github && context.github.event == "issue_comment" };"#).await;
    for (second, expected) in [("pull_request", false), ("issue_comment", true)] {
        let (context, refusal) = broker.resolve_context(
            &github::gateway(),
            Some(&AttestorGrant { namespaces: None }),
            &github::claim(vec![
                github::event("issue_comment", "delivery-1"),
                github::event(second, "delivery-2"),
            ]),
        );
        assert!(refusal.is_none());
        assert_eq!(
            broker
                .authorize_invocation(&context, &capability("cli-probe.reverse"))
                .is_ok(),
            expected
        );
    }
}

#[tokio::test]
async fn github_facts_must_match_the_attested_scope() {
    let (broker, _) = github::broker(r#"@id("allow") permit(principal,action == Dekopon::Action::"cli-probe.reverse",resource);"#).await;
    let good = github::claim(vec![github::event("issue_comment", "delivery-1")]);
    let mut foreign = github::event("issue_comment", "delivery-1");
    foreign["repository"]["fullName"] = json!("owner/foreign");
    let mut wrong_thread = github::event("issue_comment", "delivery-1");
    wrong_thread["number"] = json!(8);
    let mut slack = good.clone();
    slack.subjects =
        dekopon_core::AttestedSubject::one("drn:slack:user:team:user".parse().unwrap()).unwrap();
    let scope = slack.scope.as_mut().unwrap();
    scope.kind = ChatTransportKind::Slack;
    scope.conversation.id = "channel".into();
    scope.conversation.container = Some("team".into());
    scope.conversation.thread = Some("1712345678.000100".into());
    scope.delivery = None;
    let mut wake = good.clone();
    wake.scope.as_mut().unwrap().trigger = dekopon_broker::Trigger::Wake;
    for bad in [
        github::claim(vec![foreign]),
        github::claim(vec![wrong_thread]),
        slack,
        wake,
        github::claim(vec![github::event("issue_comment", "other-delivery")]),
    ] {
        let (_, refusal) = broker.resolve_context(
            &github::gateway(),
            Some(&AttestorGrant { namespaces: None }),
            &bad,
        );
        assert_eq!(refusal.expect("refused scope").reason, "attestation-denied");
    }
    assert!(
        broker
            .resolve_context(
                &github::gateway(),
                Some(&AttestorGrant { namespaces: None }),
                &good
            )
            .1
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_space_wake_or_probe_refuses_a_different_channel_a_dm_a_participant_or_a_message_trigger()
{
    let (broker, _) = space_broker(SPACE_PROMPT, "").await;
    let mut original = channel_claim(
        ChatTransportKind::Slack,
        ConversationKind::Thread,
        "c0123abc",
        dekopon_broker::Trigger::Wake,
    );
    original.subjects =
        dekopon_core::AttestedSubject::one("drn:slack:channel:t0123abc:c0123abc".parse().unwrap())
            .unwrap();
    let grant = AttestorGrant { namespaces: None };
    let changes: [fn(&mut Attestation); 5] = [
        |claim| claim.scope.as_mut().unwrap().conversation.id = "g0123abc".into(),
        |claim| claim.scope.as_mut().unwrap().conversation.kind = ConversationKind::DirectMessage,
        |claim| {
            claim.scope.as_mut().unwrap().conversation.kind = ConversationKind::GroupDirectMessage
        },
        |claim| claim.scope.as_mut().unwrap().participant = Some("p1".into()),
        |claim| claim.scope.as_mut().unwrap().trigger = dekopon_broker::Trigger::Message,
    ];
    for trigger in [
        dekopon_broker::Trigger::Wake,
        dekopon_broker::Trigger::Probe,
    ] {
        original.scope.as_mut().unwrap().trigger = trigger;
        assert!(
            broker
                .resolve_context(&gateway(), Some(&grant), &original)
                .1
                .is_none()
        );
        for change in changes {
            let mut claim = original.clone();
            change(&mut claim);
            let (_, refusal) = broker.resolve_context(&gateway(), Some(&grant), &claim);
            assert_eq!(
                refusal.expect("invalid space turn refused").reason,
                "attestation-denied"
            );
        }
    }
}
