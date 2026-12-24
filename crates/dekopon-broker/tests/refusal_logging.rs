#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, CapabilityRoute,
    ChatScopeClaim, ChatTransportKind, ConstraintCatalog, ConstraintSet, Conversation,
    ConversationKind, IdentityDirectory, InvocationRequest, PolicyEngine, PolicyWorld,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_capability::{EffectKind, ExecutionConstraints, InvocationOutcome};
use dekopon_core::{
    Actor, AgentId, CapabilityId, PrincipalId, ProviderId, RiskLevel, Subject, TransportId,
};
use dekopon_test_support::{CaptureLayer, Record, provider_fixture};
use tracing_subscriber::layer::SubscriberExt as _;

const TRACE_PARENT: &str = "00-0000000000000000000000000000f1c7-00000000000000f1-00";

const MAPPED_SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
const UNMAPPED_SUBJECT: &str = "drn:slack:user:t0123abc:unobody";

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

@id("broken-gate")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"broken-agent")
when { 9223372036854775807 + 1 == 0 };

@id("forbidden-gate")
forbid(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"forbidden-agent");
"#;

fn principal(name: &str) -> PrincipalId {
    name.parse().expect("valid principal fixture")
}

fn agent(name: &str) -> AgentId {
    name.parse().expect("valid agent fixture")
}

fn subject(canonical: &str) -> Subject {
    canonical.parse().expect("canonical subject fixture")
}

fn constraint_set() -> (CapabilityId, ConstraintSet) {
    (
        "cli-probe.reverse"
            .parse()
            .expect("valid capability fixture"),
        ConstraintSet {
            egress_profile: None,
            route: CapabilityRoute::Generic,
            provider: "cli-probe"
                .parse::<ProviderId>()
                .expect("valid provider fixture"),
            effect: EffectKind::ReadOnly,
            risk: RiskLevel::Low,
            constraints: ExecutionConstraints::default(),
        },
    )
}

async fn broker() -> Broker {
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("cli-probe provider fixture loads");
    let world = PolicyWorld::new(
        [principal("cpetersen"), principal("gateway")],
        [(
            "cli-probe.reverse"
                .parse::<CapabilityId>()
                .expect("capability"),
            "cli-probe".parse::<ProviderId>().expect("provider"),
        )],
    )
    .expect("the refusal world builds");
    Broker::new(
        registry,
        principal("broker-test"),
        PolicyEngine::new(POLICIES, &world).expect("the refusal policy set validates"),
        ConstraintCatalog::new([constraint_set()]).expect("one capability builds a catalog"),
        IdentityDirectory::new([(subject(MAPPED_SUBJECT), principal("cpetersen"))])
            .expect("one mapping builds a directory"),
        BrokerLimits::default(),
    )
    .expect("the broker starts")
}

fn gateway() -> AuthenticatedContext {
    AuthenticatedContext::new(
        principal("gateway"),
        Actor::Service {
            principal: principal("gateway"),
        },
    )
    .expect("gateway context binds")
}

fn grant() -> AttestorGrant {
    AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
    }
}

fn proposal(id: &str) -> InvocationRequest {
    InvocationRequest {
        id: id.parse().expect("valid invocation fixture"),
        capability: "cli-probe.reverse"
            .parse()
            .expect("valid capability fixture"),
        trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
        input: serde_json::json!({"text": "refused"}),
        secret_use: None,
    }
}

fn chat_claim(canonical: &str, agent_id: &str) -> Attestation {
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject(canonical)).expect("one-form subject"),
        agent(agent_id),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack"
                .parse::<TransportId>()
                .expect("valid transport fixture"),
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
    )
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn every_inspection_refusal_names_its_class_and_its_subject() {
    let captured = CaptureLayer::workspace();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let broker = broker().await;

    let narrow = AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:tother:*".parse().unwrap()]),
    };
    assert!(
        broker
            .capability_surface(
                &gateway(),
                Some(&narrow),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject(MAPPED_SUBJECT))
                        .expect("one-form subject"),
                    agent("some-agent")
                )),
            )
            .is_none()
    );
    assert!(captured.take_events().contains("attestation-denied"));

    let denied = proposal("invoke-policy-error");
    let refused = broker
        .invoke(
            &gateway(),
            Some(&grant()),
            Some(
                &Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject(MAPPED_SUBJECT))
                        .expect("one-form subject"),
                    agent("broken-agent"),
                )
                .bound_to(denied.id.clone()),
            ),
            denied,
            Default::default(),
        )
        .await
        .expect("a refused agent is still an accounted decision");
    assert_eq!(refused.result.outcome, InvocationOutcome::Denied);
    assert_eq!(refused.result.error.as_deref(), Some("policy-error"));
    captured.clear();

    assert!(
        broker
            .capability_surface(
                &gateway(),
                Some(&grant()),
                Some(&chat_claim(UNMAPPED_SUBJECT, "some-agent"))
            )
            .is_none()
    );
    let chat = captured.take_events();
    assert!(chat.contains("broker_capabilities_refused"), "{chat}");
    assert!(chat.contains("unmapped-subject"), "{chat}");
    assert!(chat.contains(UNMAPPED_SUBJECT), "{chat}");

    assert!(
        broker
            .run_command(
                &gateway(),
                Some(&grant()),
                Some(&chat_claim(UNMAPPED_SUBJECT, "some-agent")),
                "probe",
                &[],
                false,
            )
            .await
            .is_err()
    );
    let command = captured.take_events();
    assert!(command.contains("broker_capabilities_refused"), "{command}");
    assert!(command.contains("unmapped-subject"), "{command}");
    assert!(command.contains(UNMAPPED_SUBJECT), "{command}");

    for (index, (attestor, canonical, agent_id, reason, policies)) in [
        (
            None,
            MAPPED_SUBJECT,
            "some-agent",
            "attestation-denied",
            &[][..],
        ),
        (
            Some(grant()),
            UNMAPPED_SUBJECT,
            "some-agent",
            "unmapped-subject",
            &[][..],
        ),
        (
            Some(grant()),
            MAPPED_SUBJECT,
            "other-agent",
            "agent-denied",
            &[][..],
        ),
        (
            Some(grant()),
            MAPPED_SUBJECT,
            "forbidden-agent",
            "agent-denied",
            &["forbidden-gate"][..],
        ),
        (
            Some(grant()),
            MAPPED_SUBJECT,
            "broken-agent",
            "policy-error",
            &[][..],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        captured.clear();
        let refusal = broker
            .session_surface(
                &gateway(),
                attestor.as_ref(),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject(canonical))
                        .expect("one-form subject"),
                    agent(agent_id),
                )),
            )
            .expect_err("inspection is refused");
        match &refusal.session {
            dekopon_broker_protocol::SessionRefusal::UnmappedSubject => {
                assert_eq!(reason, "unmapped-subject")
            }
            dekopon_broker_protocol::SessionRefusal::AgentDenied { principal } => {
                assert_eq!(reason, "agent-denied");
                assert_eq!(principal.as_str(), "cpetersen");
            }
            dekopon_broker_protocol::SessionRefusal::Other => {
                assert!(reason != "unmapped-subject" && reason != "agent-denied")
            }
        }
        let inspection = captured.take_events();
        for expected in [
            "broker_capabilities_refused",
            reason,
            canonical,
            "gateway",
            agent_id,
        ] {
            assert!(
                inspection.contains(expected),
                "{expected} missing: {inspection}"
            );
        }
        for policy in policies {
            assert!(inspection.contains(policy), "{inspection}");
        }
        if reason == "policy-error" {
            assert!(!inspection.contains("agent-denied"), "{inspection}");
        }

        let request = proposal(&format!("invoke-chat-{index}"));
        let identifier = request.id.clone();
        let refused = broker
            .invoke(
                &gateway(),
                attestor.as_ref(),
                Some(&chat_claim(canonical, agent_id).bound_to(identifier.clone())),
                request,
                Default::default(),
            )
            .await
            .expect("a refused chat proposal is still an accounted decision");
        assert_eq!(refused.result.outcome, InvocationOutcome::Denied);
        assert_eq!(
            refused.result.error.as_deref(),
            Some("chat-attestation-denied"),
            "the wire answer is the same literal for every class ({agent_id})"
        );

        let invocation = identifier.to_string();
        let records = captured.events_where(
            "dekopon_broker::audit",
            &[
                ("audit.event", "broker.decision"),
                ("invocation.id", &invocation),
            ],
        );
        let decision = records.first().expect("the refusal is recorded");
        assert_eq!(
            decision.field("decision.reason"),
            Some(reason),
            "{agent_id}"
        );
        assert_eq!(
            decision
                .field("policy.ids")
                .map_or_else(Vec::new, |ids| ids.split(',').collect()),
            policies,
            "{agent_id}"
        );
    }
    captured.clear();

    assert!(
        broker
            .capability_surface(
                &gateway(),
                Some(&grant()),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject(MAPPED_SUBJECT))
                        .expect("one-form subject"),
                    agent("some-agent")
                )),
            )
            .is_some()
    );
    let allowed = captured.take_events();
    assert!(
        !allowed.contains("broker_capabilities_refused"),
        "{allowed}"
    );
}

#[tokio::test]
async fn out_of_namespace_subjects_keep_the_same_opaque_refusal_whether_mapped_or_not() {
    let broker = broker().await;
    let outside = AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:tother:*".parse().unwrap()]),
    };
    for canonical in [MAPPED_SUBJECT, UNMAPPED_SUBJECT] {
        let refusal = broker
            .session_surface(
                &gateway(),
                Some(&outside),
                Some(&Attestation::for_subject(
                    dekopon_core::AttestedSubject::one(subject(canonical))
                        .expect("one-form subject"),
                    agent("some-agent"),
                )),
            )
            .expect_err("out-of-namespace inspection is refused");
        assert!(matches!(
            refusal.session,
            dekopon_broker_protocol::SessionRefusal::Other
        ));
        let response = dekopon_broker_protocol::ResponseEnvelope::session_refused(&refusal.session);
        let expected = dekopon_broker_protocol::ResponseEnvelope::error(
            dekopon_broker_protocol::ERROR_UNAUTHENTICATED,
            "attestation refused: no attestor authority for this subject",
        );
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }
}

#[tokio::test]
async fn omitted_namespaces_allow_the_unmapped_refusal_cause() {
    let broker = broker().await;
    let grant = AttestorGrant { namespaces: None };
    let refusal = broker
        .session_surface(
            &gateway(),
            Some(&grant),
            Some(&Attestation::for_subject(
                dekopon_core::AttestedSubject::one(subject(UNMAPPED_SUBJECT))
                    .expect("one-form subject"),
                agent("some-agent"),
            )),
        )
        .expect_err("unmapped inspection is refused");
    assert!(matches!(
        refusal.session,
        dekopon_broker_protocol::SessionRefusal::UnmappedSubject
    ));
    let response = dekopon_broker_protocol::ResponseEnvelope::session_refused(&refusal.session);
    let expected = dekopon_broker_protocol::ResponseEnvelope::error(
        "unmapped-subject",
        "subject is not mapped",
    );
    assert_eq!(
        serde_json::to_value(response).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
}

fn inspect(broker: &Broker, canonical: &str, agent_id: &str) {
    broker
        .session_surface(
            &gateway(),
            Some(&grant()),
            Some(&chat_claim(canonical, agent_id)),
        )
        .expect_err("inspection is refused");
}

fn refusal_levels(captured: &CaptureLayer, canonical: &str) -> Vec<&'static str> {
    captured
        .events_where(
            "dekopon_broker",
            &[
                ("event", "broker_capabilities_refused"),
                ("subject", canonical),
            ],
        )
        .into_iter()
        .filter_map(|record| match record {
            Record::Event { level, .. } => Some(level),
            Record::Span { .. } => None,
        })
        .collect()
}

#[tokio::test]
async fn an_unmapped_subject_warns_once_whichever_call_met_it() {
    const SECOND: &str = "drn:slack:user:t0123abc:usecond";
    let captured = CaptureLayer::workspace();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let broker = broker().await;

    inspect(&broker, UNMAPPED_SUBJECT, "some-agent");
    broker
        .run_command(
            &gateway(),
            Some(&grant()),
            Some(&chat_claim(UNMAPPED_SUBJECT, "some-agent")),
            "probe",
            &[],
            false,
        )
        .await
        .expect_err("the command is refused");
    inspect(&broker, SECOND, "some-agent");
    assert_eq!(
        refusal_levels(&captured, UNMAPPED_SUBJECT),
        ["WARN", "INFO"]
    );
    assert_eq!(refusal_levels(&captured, SECOND), ["WARN"]);

    let refusals = captured.events_where(
        "dekopon_broker",
        &[
            ("event", "broker_capabilities_refused"),
            ("subject", UNMAPPED_SUBJECT),
        ],
    );
    for (name, value) in [
        ("error.type", "unmapped-subject"),
        ("policy_ids", "[]"),
        ("agent", "some-agent"),
        ("via", "gateway"),
    ] {
        for refusal in &refusals {
            assert_eq!(refusal.field(name), Some(value), "{name}");
        }
    }

    for _ in 0..2 {
        inspect(&broker, MAPPED_SUBJECT, "other-agent");
    }
    assert_eq!(refusal_levels(&captured, MAPPED_SUBJECT), ["WARN", "WARN"]);

    let reloaded = self::broker().await;
    inspect(&reloaded, UNMAPPED_SUBJECT, "some-agent");
    assert_eq!(
        refusal_levels(&captured, UNMAPPED_SUBJECT),
        ["WARN", "INFO", "WARN"]
    );
}

#[tokio::test]
async fn a_full_set_of_unmapped_subjects_is_emptied_and_warns_again() {
    let captured = CaptureLayer::workspace();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
    let broker = broker().await;

    inspect(&broker, UNMAPPED_SUBJECT, "some-agent");
    for other in 1..1024 {
        inspect(
            &broker,
            &format!("drn:slack:user:t0123abc:uother{other}"),
            "some-agent",
        );
    }
    inspect(&broker, UNMAPPED_SUBJECT, "some-agent");
    inspect(&broker, "drn:slack:user:t0123abc:uother1024", "some-agent");
    inspect(&broker, UNMAPPED_SUBJECT, "some-agent");
    assert_eq!(
        refusal_levels(&captured, UNMAPPED_SUBJECT),
        ["WARN", "INFO", "WARN"]
    );
}
