#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![allow(clippy::unwrap_used)]

use dekopon_broker::{
    AuthenticatedContext, Broker, BrokerLimits, CapabilityRoute, ChatScopeClaim, ChatTransportKind,
    ConstraintCatalog, ConstraintSet, Conversation, ConversationKind, IdentityDirectory,
    InvocationRequest, PolicyEngine, PolicyWorld, Trigger,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_capability::{EffectKind, ExecutionConstraints};
use dekopon_core::{Actor, CapabilityId, PrincipalId, ProviderId, RiskLevel};
use dekopon_test_support::{CaptureLayer, provider_fixture};
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::SubscriberExt as _;

const TRACE_PARENT: &str = "00-0000000000000000000000000000f1c7-00000000000000f1-00";

const POLICIES: &str = r#"
@id("allow-reverse")
permit(principal == Dekopon::Principal::"caller",
       action == Dekopon::Action::"cli-probe.reverse",
       resource == Dekopon::Provider::"cli-probe");
"#;

fn principal(name: &str) -> PrincipalId {
    name.parse().expect("valid principal fixture")
}

fn constraint_set() -> (CapabilityId, ConstraintSet) {
    (
        "cli-probe.reverse"
            .parse()
            .expect("valid capability fixture"),
        ConstraintSet {
            egress_profile: None,
            default_secret_use: None,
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
        [principal("caller")],
        [(
            "cli-probe.reverse"
                .parse::<CapabilityId>()
                .expect("capability"),
            "cli-probe".parse::<ProviderId>().expect("provider"),
        )],
    )
    .expect("the world builds");
    Broker::new(
        registry,
        principal("broker-test"),
        PolicyEngine::new(POLICIES, &world).expect("the policy set validates"),
        ConstraintCatalog::new([constraint_set()]).expect("one capability builds a catalog"),
        IdentityDirectory::empty(),
        BrokerLimits::default(),
    )
    .expect("the broker starts")
}

#[tokio::test]
async fn a_job_leg_authorization_records_its_trigger() {
    let captured = CaptureLayer::workspace();
    let subscriber = tracing_subscriber::registry().with(captured.clone());
    let broker = broker().await;
    let scope = ChatScopeClaim {
        level: None,
        participant: None,
        github: None,
        transport: "slack".parse().expect("transport"),
        kind: ChatTransportKind::Slack,
        conversation: Conversation {
            kind: ConversationKind::Channel,
            container: None,
            id: "c0123abc".to_owned(),
            thread: None,
        },
        delivery: None,
        trigger: Trigger::Job,
    };
    let context = AuthenticatedContext::attested_chat(
        principal("caller"),
        Actor::Service {
            principal: principal("caller"),
        },
        principal("gateway"),
        "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        scope,
    )
    .expect("job context");
    broker
        .invoke(
            &context,
            None,
            None,
            InvocationRequest {
                id: "job-call".parse().expect("invocation"),
                capability: "cli-probe.upper".parse().expect("capability"),
                trace_parent: TRACE_PARENT.parse().expect("traceparent"),
                input: serde_json::json!({"text": "denied"}),
                secret_use: None,
            },
            Default::default(),
        )
        .with_subscriber(subscriber)
        .await
        .expect("denial is accounted");
    let authorize = captured
        .spans()
        .into_iter()
        .find(|(name, fields)| *name == "broker.authorize" && fields.contains("trigger=\"job\""))
        .expect("authorization span with job trigger")
        .1;
    assert!(authorize.contains("trigger=\"job\""), "{authorize}");
}
