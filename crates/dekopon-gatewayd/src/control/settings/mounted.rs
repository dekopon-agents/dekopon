use std::{
    collections::BTreeMap,
    future::pending,
    sync::atomic::{AtomicU16, AtomicUsize, Ordering},
};

use async_trait::async_trait;
use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog,
    ConstraintSet, IdentityDirectory, InvocationRequest, PolicyEngine, PolicyWorld, SecretCatalog,
    SecretMaterial, SecretResolutionError, SecretResolver, SecretUseBinding, SignedLogin,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry, Streams, asset::AssetInputs,
};
use dekopon_broker_protocol::{
    ChatScopeClaim, CommandRunOutcome, Trigger,
    gateway_control::{ConfirmedKey, SETTINGS_PATH},
};
use dekopon_capability::{
    ExecutionConstraints, HttpConstraints, HttpPathRule, InvocationOutcome, InvocationResult,
};
use dekopon_core::{Actor, AttestedSubject, CapabilityId, PrincipalId, SecretDrn, SecretSinkKind};
use dekopon_http_host::LoopbackHttpsPin;
use dekopon_model_proxy::tls::{Listener, server_only_config};
use serde_json::{Value, json};

use crate::{
    control::{
        router,
        tests::{routes_with_authored_prompt, scope, signing_fixture, stores},
    },
    store::{DurableSettings, SyncMode},
};

use super::*;

const READ: &str = "gateway-control.settings.read";
const PATCH: &str = "gateway-control.settings.patch";
const READ_SECRET: &str = "drn:secret:settings/read";
const PATCH_SECRET: &str = "drn:secret:settings/patch";

struct SettingsSigner(ConfirmedKey);

impl std::fmt::Debug for SettingsSigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SettingsSigner")
    }
}

#[async_trait]
impl SecretResolver for SettingsSigner {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        let (id, operation) = match secret.as_str() {
            READ_SECRET => ("get", SETTINGS_READ_OPERATION),
            PATCH_SECRET => ("patch", SETTINGS_PATCH_OPERATION),
            _ => {
                return Err(SecretResolutionError::permanent("unknown-settings-fixture"));
            }
        };
        Ok(SecretMaterial::signed(
            self.0.clone(),
            SignedLogin {
                operations: Arc::new(BTreeMap::from([(id.into(), operation.into())])),
                exchange: None,
            },
        ))
    }
}

#[tokio::test]
async fn mounted_settings_commands_apply_and_reset_only_broker_approved_patches() {
    let directory = tempfile::tempdir().unwrap();
    let store = DurableStore::acquire(&DurableSettings {
        path: directory.path().join("settings.sqlite"),
        sync: SyncMode::Normal,
    })
    .unwrap()
    .store;
    let tls = rcgen::generate_simple_self_signed(vec!["settings.test".to_owned()]).unwrap();
    let certificate = tls.cert.pem();
    let cert = directory.path().join("cert.pem");
    let key_file = directory.path().join("key.pem");
    std::fs::write(&cert, &certificate).unwrap();
    std::fs::write(&key_file, tls.signing_key.serialize_pem()).unwrap();
    let listener = Listener::bind_server(
        "127.0.0.1:0".parse().unwrap(),
        server_only_config(&cert, &key_file).unwrap(),
    )
    .await
    .unwrap();
    let address = listener.local_addr().unwrap();
    let authority = format!("settings.test:{}", address.port());
    let origin = format!("https://{authority}");
    let (signer, verifier) = signing_fixture(directory.path(), &origin).await;
    let count = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&count);
    let last_status = Arc::new(AtomicU16::new(0));
    let seen_status = Arc::clone(&last_status);
    const OPERATOR_TEXT: &str = "Operator-authored fixture content ";
    let long_authored = format!("{}end.", OPERATOR_TEXT.repeat(400));
    let app = router(
        routes_with_authored_prompt(&long_authored, true).await,
        verifier,
        stores(Some(Arc::clone(&store))),
        crate::session::MailRoom::idle(),
        crate::children::tests::idle(),
    )
    .layer(axum::middleware::from_fn(
        move |request, next: axum::middleware::Next| {
            let calls = Arc::clone(&calls);
            let seen_status = Arc::clone(&seen_status);
            async move {
                let response = next.run(request).await;
                seen_status.store(response.status().as_u16(), Ordering::Relaxed);
                calls.fetch_add(1, Ordering::Relaxed);
                response
            }
        },
    ));
    let server = tokio::spawn(listener.serve(app, 1, pending()));
    let pin = LoopbackHttpsPin::new(&authority, address, certificate.into_bytes()).unwrap();
    let broker = broker(authority, origin, pin, signer).await;
    let authored = "authored";
    let long_private = "private".repeat(285) + " text";
    assert_eq!(long_private.len(), 2_000);
    let set_prompt = json!({"set":{"promptInstructions": long_private}}).to_string();
    for (ordinal, (patch, expected, reaches_gateway)) in [
        (None, Some(("plain", authored)), true),
        (
            Some(r#"{"set":{"progressDetail":"detailed"}}"#),
            Some(("detailed", authored)),
            true,
        ),
        (None, Some(("detailed", authored)), true),
        (Some(r#"{"set":{"progressDetail":"off"}}"#), None, false),
        (
            Some(r#"{"set":{"progressDetail":"off"},"set":{}}"#),
            None,
            false,
        ),
        (Some(r#"{"set":["off"]}"#), None, true),
        (None, Some(("detailed", authored)), true),
        (
            Some(set_prompt.as_str()),
            Some(("detailed", "override")),
            true,
        ),
        (None, Some(("detailed", "override")), true),
        (
            Some(r#"{"set":{"promptInstructions":true,"progressDetail":"plain"}}"#),
            None,
            true,
        ),
        (None, Some(("detailed", "override")), true),
        (
            Some(r#"{"reset":["progressDetail","promptInstructions"]}"#),
            Some(("plain", authored)),
            true,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let before = count.load(Ordering::Relaxed);
        let (result, bytes) = invoke(&broker, patch, ordinal).await;
        if let Some((progress_detail, prompt_instructions)) = expected {
            assert_eq!(
                result.outcome,
                InvocationOutcome::Succeeded,
                "case {ordinal}: {result:?}, gateway status {} and count {}",
                last_status.load(Ordering::Relaxed),
                count.load(Ordering::Relaxed)
            );
            assert_private_view(
                &bytes,
                progress_detail,
                prompt_instructions,
                &[OPERATOR_TEXT, &long_private],
            );
            if prompt_instructions == "override" {
                let owned = store
                    .settings(&"alice".parse().unwrap(), &"reviewer".parse().unwrap())
                    .unwrap();
                assert_eq!(owned.prompt_instructions(), Some(long_private.as_str()));
            }
        } else {
            if reaches_gateway {
                assert_eq!(result.outcome, InvocationOutcome::Failed);
                assert_eq!(result.error.as_deref(), Some("provider-failure"));
                assert_eq!(last_status.load(Ordering::Relaxed), 400);
            } else {
                assert_eq!(result.outcome, InvocationOutcome::Denied);
                assert_eq!(result.error.as_deref(), Some("denied"));
            }
            assert!(bytes.is_empty());
        }
        assert_eq!(
            count.load(Ordering::Relaxed),
            before + usize::from(reaches_gateway)
        );
    }
    assert_footer_settings(&broker).await;
    assert_footer_template(&broker).await;
    assert_thread_models(&broker).await;
    assert_repeating_wakes(&broker).await;
    server.abort();
    let _stopped = server.await;
}

async fn assert_repeating_wakes(broker: &Broker) {
    let mut pause = None;
    for (index, (patch, expected)) in [
        (None, Some("ask")),
        (Some(r#"{"set":{"repeatingWakes":"never"}}"#), Some("never")),
        (
            Some(r#"{"preview":true,"set":{"repeatingWakes":"yes"}}"#),
            Some("yes"),
        ),
        (None, Some("never")),
        (Some(r#"{"set":{"repeatingWakes":"notFor30Days"}}"#), None),
        (None, None),
        (Some(r#"{"set":{"repeatingWakes":"yes"}}"#), Some("yes")),
        (None, Some("yes")),
        (Some(r#"{"reset":["repeatingWakes"]}"#), Some("ask")),
        (None, Some("ask")),
    ]
    .into_iter()
    .enumerate()
    {
        let (result, bytes) = invoke(broker, patch, index + 400).await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        let choice = &view["effective"]["repeatingWakes"];
        if let Some(expected) = expected {
            assert_eq!(choice, expected);
        } else {
            let until = humantime::parse_rfc3339(choice["notUntil"].as_str().unwrap()).unwrap();
            assert_eq!(*pause.get_or_insert(until), until);
        }
    }
}

async fn assert_thread_models(broker: &Broker) {
    for (index, (id, model)) in [("uinherited", "second-model"), ("ucustom", "local-qwen")]
        .into_iter()
        .enumerate()
    {
        let mut named = scope("reviewer", id);
        named.subject = dekopon_core::Subject::slack_user("t0123abc", id).unwrap();
        let (result, bytes) = invoke_as(broker, named, None, index + 210).await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(view["defaults"]["allowedThreadModels"], json!([model]));
        assert_eq!(view["effective"]["threadModel"], "local-qwen");
    }
    for (index, (patch, expected)) in [
        (None, "local-qwen"),
        (
            Some(r#"{"preview":true,"set":{"threadModel":"second-model"}}"#),
            "second-model",
        ),
        (None, "local-qwen"),
        (
            Some(r#"{"set":{"threadModel":"second-model"}}"#),
            "second-model",
        ),
        (None, "second-model"),
        (Some(r#"{"reset":["threadModel"]}"#), "local-qwen"),
        (None, "local-qwen"),
    ]
    .into_iter()
    .enumerate()
    {
        let (result, bytes) = invoke(broker, patch, index + 200).await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            view["defaults"]["allowedThreadModels"],
            json!(["second-model"])
        );
        assert_eq!(view["defaults"]["threadModel"], "local-qwen");
        assert_eq!(view["effective"]["threadModel"], expected);
    }
}

async fn assert_footer_template(broker: &Broker) {
    let bad = r#"{"set":{"footerTemplate":"{{ frist_token }}"}}"#;
    let (result, bytes) = invoke(broker, Some(bad), 300).await;
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    assert!(bytes.is_empty());
    let reason = result.detail.unwrap().message;
    println!("{reason}");
    assert!(
        reason.starts_with("unknown variable frist_token; use model, effort,"),
        "{reason}"
    );
    let good =
        r#"{"set":{"footerTemplate":"{% if first_token > 5 %}slow{% else %}fast{% endif %}"}}"#;
    for (index, patch) in [Some(good), None].into_iter().enumerate() {
        let (result, bytes) = invoke(broker, patch, index + 301).await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        println!("{} bytes", bytes.len());
        assert_eq!(view["footerTemplate"]["sample"], "fast");
        assert_eq!(view["effective"].is_object(), patch.is_none());
    }
}

async fn assert_footer_settings(broker: &Broker) {
    let sample = "queue 180 s · 10 s · 🔥 (retry ☃️)";
    let standard = "model-a · 2 steps · 10 s";
    for (index, (patch, line)) in [
        (
            Some(r#"{"preview":true,"set":{"footer":["queueWait","workTime","cache"]}}"#),
            sample,
        ),
        (None, standard),
        (
            Some(r#"{"set":{"footer":["queueWait","workTime","cache"]}}"#),
            sample,
        ),
        (None, sample),
        (Some(r#"{"reset":["footer"]}"#), standard),
        (None, standard),
    ]
    .into_iter()
    .enumerate()
    {
        let (result, bytes) = invoke(broker, patch, index + 100).await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let view: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(view["effective"]["footerPreview"], line);
    }
}

fn assert_private_view(bytes: &[u8], progress_detail: &str, source: &str, hidden: &[&str]) {
    let view: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(view["effective"]["progressDetail"], progress_detail);
    assert_eq!(view["effective"]["promptInstructionsSource"], source);
    assert_eq!(view["defaults"]["hasAuthoredPrompt"], true);
    assert_eq!(view["defaults"]["privatePromptOverrides"], true);
    assert!(view["defaults"].get("promptInstructions").is_none());
    assert!(view["effective"].get("promptInstructions").is_none());
    assert!(
        view["overrides"]["promptInstructions"]
            .get("value")
            .is_none()
    );
    assert!(view["schema"]["description"].is_string());
    assert_eq!(
        view["reactionsOnMyAnswersHere"].is_object(),
        view["footerTemplate"].is_object()
    );
    let response = String::from_utf8_lossy(bytes);
    for text in hidden {
        assert!(!response.contains(text));
    }
}

async fn invoke(
    broker: &Broker,
    patch: Option<&str>,
    ordinal: usize,
) -> (InvocationResult, Vec<u8>) {
    invoke_as(broker, scope("reviewer", "first"), patch, ordinal).await
}

async fn invoke_as(
    broker: &Broker,
    mut scope: Scope,
    patch: Option<&str>,
    ordinal: usize,
) -> (InvocationResult, Vec<u8>) {
    scope.conversation.thread = Some("1700000000.000001".to_owned());
    scope.conversation.container = Some("t0123abc".to_owned());
    let principal: PrincipalId = "gateway".parse().unwrap();
    let peer = AuthenticatedContext::new(principal.clone(), Actor::Service { principal }).unwrap();
    let grant = AttestorGrant { namespaces: None };
    let invocation: dekopon_core::InvocationId = format!("settings-{ordinal}").parse().unwrap();
    let attestation = Attestation::for_chat(
        AttestedSubject::one(scope.subject).unwrap(),
        scope.agent,
        ChatScopeClaim {
            level: None,
            kind: ChatTransportKind::Slack,
            transport: scope.transport,
            conversation: scope.conversation,
            trigger: Trigger::Message,
            delivery: None,
            participant: None,
            github: None,
        },
    )
    .bound_to(invocation.clone());
    let mut argv = vec!["settings".to_owned()];
    if let Some(patch) = patch {
        argv.extend(["patch".to_owned(), "--json".to_owned(), patch.to_owned()]);
    } else {
        argv.push("show".to_owned());
    }
    let outcome = broker
        .run_command(
            &peer,
            Some(&grant),
            Some(&attestation),
            "dekopon",
            &argv,
            false,
        )
        .await
        .unwrap();
    let CommandRunOutcome::Proposed {
        capability,
        input,
        memory: None,
        secret_use,
    } = outcome
    else {
        panic!("the mounted command refused to propose: {outcome:?}");
    };
    assert_eq!(
        capability.as_str(),
        if patch.is_some() { PATCH } else { READ }
    );
    let (host, mut output) = std::os::unix::net::UnixStream::pair().unwrap();
    let stdout = std::thread::spawn(move || {
        use std::io::Read as _;
        let mut bytes = Vec::new();
        output.read_to_end(&mut bytes).unwrap();
        bytes
    });
    let result = broker
        .invoke(
            &peer,
            Some(&grant),
            Some(&attestation),
            InvocationRequest {
                id: invocation,
                trace_parent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                    .parse()
                    .unwrap(),
                capability,
                input,
                memory: None,
                secret_use,
            },
            AssetInputs {
                streams: Some(Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..AssetInputs::default()
            },
        )
        .await
        .unwrap()
        .result;
    (result, stdout.join().unwrap())
}

async fn broker(
    authority: String,
    origin: String,
    pin: LoopbackHttpsPin,
    signer: ConfirmedKey,
) -> Broker {
    dekopon_broker_host::enable_test_component_memoization();
    let provider = "gateway-control"
        .parse::<dekopon_core::ProviderId>()
        .unwrap();
    let actor = "alice".parse::<PrincipalId>().unwrap();
    let cases = [(READ, READ_SECRET, "GET"), (PATCH, PATCH_SECRET, "PATCH")];
    let mut bindings = Vec::new();
    let mut constraints = Vec::new();
    for (capability, secret, method) in cases {
        let capability = capability.parse::<CapabilityId>().unwrap();
        let secret = secret.parse::<SecretDrn>().unwrap();
        bindings.push(SecretUseBinding {
            binding_id: method.to_ascii_lowercase(),
            secret,
            capabilities: [capability.clone()].into(),
            sink: SecretSinkKind::HttpBearer,
            basic_username: None,
            header: None,
            allowed_hosts: vec![authority.clone()],
            allowed_methods: vec![method.to_owned()],
            allowed_paths: vec![HttpPathRule::Exact {
                path: SETTINGS_PATH.to_owned(),
            }],
            allow_query: false,
            max_injections: 1,
        });
        constraints.push((
            capability,
            ConstraintSet {
                provider: provider.clone(),
                egress_profile: None,
                constraints: ExecutionConstraints {
                    timeout_ms: 5_000,
                    http: Some(HttpConstraints {
                        allowed_hosts: vec![authority.clone()],
                        allowed_methods: vec![method.to_owned()],
                        max_requests: 1,
                        max_request_bytes: 4096,
                        max_response_bytes: 4096,
                        allow_plaintext_loopback: false,
                        propagate_trace: false,
                        request_templates: Vec::new(),
                        signed_download: None,
                    }),
                    storage: None,
                    asset: None,
                    secret_use: None,
                },
            },
        ));
    }
    let host = BrokerHostOptions {
        provider_settings: Arc::new(BTreeMap::from([(
            provider.clone(),
            json!({"origin": origin}).to_string(),
        )])),
        loopback_https_pin: Some(pin),
        ..BrokerHostOptions::default()
    };
    let artifact = dekopon_test_support::provider_fixture("gateway-control-provider.wasm");
    let registry = BrokerProviderRegistry::load_with_options(
        [artifact],
        BrokerHostLimits::default(),
        None,
        &host,
    )
    .await
    .unwrap();
    let world = PolicyWorld::new(
        [actor.clone()],
        constraints
            .iter()
            .map(|(capability, _)| (capability.clone(), provider.clone())),
    )
    .unwrap()
    .with_secrets(bindings.iter().map(|binding| binding.secret.clone()));
    let cedar = format!(
        r#"
        @id("prompt")
        permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("reads")
        permit(principal, action == Dekopon::Action::"{READ}", resource);
        @id("patches")
        permit(principal, action == Dekopon::Action::"{PATCH}", resource);
        @id("secret")
        permit(principal, action == Dekopon::Action::"secret.use", resource);
        @id("deny-off")
        forbid(principal, action == Dekopon::Action::"{PATCH}", resource)
          when {{ context has request }}
          when {{ context.request has body
            && context.request.body == {{ set: {{ progressDetail: "off" }} }} }};
    "#
    );
    Broker::new(
        registry,
        "broker".parse().unwrap(),
        PolicyEngine::new(&cedar, &world).unwrap(),
        ConstraintCatalog::new(constraints)
            .unwrap()
            .with_agent_credentials(
                serde_json::from_value(json!({"reviewer": {
                    "gateway-control": {"default": [READ_SECRET, PATCH_SECRET]}
                }}))
                .unwrap(),
            ),
        IdentityDirectory::new(["u9xyz", "uinherited", "ucustom"].map(|id| {
            (
                dekopon_core::Subject::slack_user("t0123abc", id).unwrap(),
                actor.clone(),
            )
        }))
        .unwrap(),
        BrokerLimits::default(),
    )
    .unwrap()
    .with_secret_catalog(SecretCatalog::new(bindings, Arc::new(SettingsSigner(signer))).unwrap())
    .unwrap()
}
