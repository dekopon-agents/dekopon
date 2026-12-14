#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

mod fixture;

use dekopon_broker_host::asset::AssetInputs;
use dekopon_broker_host::{BrokerHostError, BrokerHostLimits, BrokerProviderRegistry};
use dekopon_broker_protocol::{AssetEncoding, AssetRow};
use dekopon_capability::AssetConstraints;
use dekopon_capability::{
    AuthorizedInvocation, ExecutionConstraints, HttpConstraints, ProposedInvocation,
    broker::AuthorizationGate,
};
use dekopon_core::base64::{Engine as _, STANDARD};
use dekopon_core::{Actor, AgentId, CapabilityId, InvocationId, PrincipalId, TraceId};
use dekopon_http_host::asset::AssetDirectory;
use dekopon_test_support::{CaptureLayer, LoopbackServer, provider_fixture};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

fn authorized(
    capability: CapabilityId,
    input: Value,
    constraints: ExecutionConstraints,
) -> AuthorizedInvocation {
    let provider = capability
        .as_str()
        .split('.')
        .next()
        .expect("fixture capability has a provider prefix")
        .to_owned();
    authorized_for(&provider, capability, input, constraints)
}

fn authorized_for(
    provider: &str,
    capability: CapabilityId,
    input: Value,
    constraints: ExecutionConstraints,
) -> AuthorizedInvocation {
    let proposal = ProposedInvocation::new(
        "invoke-test"
            .parse::<InvocationId>()
            .expect("valid invocation fixture"),
        capability,
        Actor::Agent {
            agent: "provider-test"
                .parse::<AgentId>()
                .expect("valid agent fixture"),
        },
        "0000000000000000000000000000f1c7"
            .parse::<TraceId>()
            .expect("valid trace fixture"),
        input,
    );
    AuthorizationGate::new()
        .authorize(
            proposal,
            provider.parse().expect("valid provider fixture"),
            "decision-test".to_owned(),
            "broker-test"
                .parse::<PrincipalId>()
                .expect("valid principal fixture"),
            "a".repeat(64),
            constraints,
        )
        .expect("test broker authorizes bounded fixture")
}

fn http_constraints(authority: String, method: &str) -> ExecutionConstraints {
    ExecutionConstraints {
        asset: None,
        timeout_ms: 5_000,
        http: Some(HttpConstraints {
            allowed_hosts: vec![authority],
            allowed_methods: vec![method.to_owned()],
            max_requests: 1,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        }),
        storage: None,
        secret_use: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn direct_wit_lists_are_bounded_before_payload_copy_and_non_http_reads_record_decoded_hashes()
{
    let capture = CaptureLayer::workspace();
    tracing_subscriber::registry().with(capture.clone()).init();
    let root = tempfile::tempdir().unwrap();
    let directory = AssetDirectory::new(root.path().to_owned(), 65536);
    let mut registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits {
            fuel: 1_000_000_000,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    registry.set_assets(directory.clone());
    let mut raw_registry = BrokerProviderRegistry::load(
        [provider_fixture("http-raw-probe-provider.wasm")],
        BrokerHostLimits {
            fuel: 1_000_000_000,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    raw_registry.set_assets(directory.clone());
    let constraints = ExecutionConstraints {
        asset: Some(AssetConstraints {
            attach: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    for bytes in [65536, 65537, 8 * 1024 * 1024] {
        let (streams, stdout) = fixture::piped_stdout();
        let result = raw_registry
            .invoke(
                authorized(
                    "http-probe.fetch".parse().unwrap(),
                    json!({"assetMode":"direct-write", "bytes":bytes}),
                    constraints.clone(),
                ),
                None,
                streams,
            )
            .await;
        if bytes == 65536 {
            assert_eq!(result.unwrap().assets.attached[0].bytes, bytes as u64);
            assert_eq!(stdout.json(), json!({"caught":false}));
        } else {
            let BrokerHostError::HostCallRejected {
                reason: dekopon_broker_host::HostCallRejection::AssetCallRejected(detail),
                ..
            } = *result.unwrap_err().error
            else {
                panic!("the host must retain the caught asset refusal");
            };
            assert_eq!(
                detail.code,
                dekopon_provider_sdk::asset::AssetErrorCode::TooLarge
            );
            assert_eq!(
                detail.message,
                format!(
                    "asset write chunk would require {bytes} bytes, over the 65536 byte limit. Process the original in smaller parts."
                )
            );
            assert_eq!(stdout.json(), json!({"caught":true}));
        }
        let summaries = capture.events_where(
            "dekopon_broker_host::asset",
            &[("asset.write.guest_bytes", &bytes.to_string())],
        );
        assert_eq!(summaries.len(), 1);
        let summary = &summaries[0];
        let copied = if bytes == 65536 { "65536" } else { "0" };
        assert_eq!(summary.field("asset.write.copied_bytes"), Some(copied));
        assert_eq!(summary.field("asset.stored_bytes"), Some(copied));
        if bytes > 65536 {
            assert_eq!(summary.field("outcome"), Some("failed"));
            assert_eq!(summary.field("error.offset"), Some("0"));
            assert_eq!(summary.field("asset.sha256"), None);
        }
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        directory
            .allocate()
            .await
            .unwrap()
            .write(vec![0; 65536])
            .await
            .unwrap();
    }
    let payload = b"non-http-private-asset-payload-not-for-traces";
    let hash = Sha256::digest(payload)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    for (id, encoding, bytes) in [
        (41, AssetEncoding::Identity, payload.to_vec()),
        (
            42,
            AssetEncoding::Base64,
            STANDARD.encode(payload).into_bytes(),
        ),
    ] {
        let (piped, stdout) = fixture::piped_stdout();
        let inputs = with_asset(piped, id, encoding, &bytes);
        let _result = registry
            .invoke(
                authorized(
                    "http-probe.fetch".parse().unwrap(),
                    json!({"assetMode":"read", "reference":format!("chat-asset:{id}")}),
                    constraints.clone(),
                ),
                None,
                inputs,
            )
            .await
            .unwrap();
        assert_eq!(stdout.json(), json!({"read":payload.len()}));
        let records = capture.records();
        let id = id.to_string();
        let hashes = records
            .iter()
            .filter(|record| {
                matches!(record, dekopon_test_support::Record::Event { scope, .. } if scope.contains(&"provider.invoke"))
                    && record.field("asset.id") == Some(id.as_str())
                    && record.field("asset.sha256") == Some(hash.as_str())
                    && record.field("asset.content_type") == Some("text/plain")
            })
            .count();
        assert_eq!(hashes, 1);
    }
    streamed_asset_trace(&registry, &capture).await;
    assert!(
        !capture
            .spans()
            .iter()
            .any(|(name, _)| matches!(*name, "asset.decode" | "asset.encode"))
    );
    assert!(
        !capture
            .events_text()
            .contains(std::str::from_utf8(payload).unwrap())
    );
    assert!(
        !capture
            .spans_text()
            .contains(std::str::from_utf8(payload).unwrap())
    );
    assert!(!capture.events_text().contains(&STANDARD.encode(payload)));

    let tight_directory = AssetDirectory::new(root.path().to_owned(), 1);
    registry.set_assets(tight_directory.clone());
    raw_registry.set_assets(tight_directory.clone());
    for after in ["return", "spin", "http-denied"] {
        let mut bounded = constraints.clone();
        if after == "spin" {
            bounded.timeout_ms = 50;
        }
        let result = raw_registry
            .invoke(
                authorized(
                    "http-probe.fetch".parse().unwrap(),
                    json!({"assetMode":"direct-write", "bytes":2, "afterWriteError":after}),
                    bounded,
                ),
                None,
                AssetInputs::default(),
            )
            .await
            .unwrap_err();
        assert!(matches!(*result.error, BrokerHostError::AssetOverBudget));
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        tight_directory
            .allocate()
            .await
            .unwrap()
            .write(vec![0])
            .await
            .unwrap();
    }
    for caught in [false, true] {
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let mut constraints = http_constraints(server.authority().to_owned(), "POST");
        constraints.asset = Some(AssetConstraints {
            attach: true,
            ..Default::default()
        });
        let result = registry.invoke(authorized("http-probe.fetch".parse().unwrap(), json!({"assetMode":"stream", "references":[], "uri":server.url(), "catch_stream_error":caught}), constraints), None, AssetInputs::default()).await.unwrap_err();
        assert!(matches!(*result.error, BrokerHostError::AssetOverBudget));
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        server.join();
    }
}

fn with_asset(
    mut inputs: AssetInputs,
    id: u64,
    encoding: AssetEncoding,
    bytes: &[u8],
) -> AssetInputs {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), bytes).unwrap();
    inputs.rows.push(AssetRow {
        id,
        content_type: "text/plain".to_owned(),
        encoding,
        bytes: Some(bytes.len() as u64),
        origin: "chat".to_owned(),
        sent: false,
        derived: None,
    });
    inputs
        .descriptors
        .push(std::fs::File::open(file.path()).unwrap().into());
    inputs
}

async fn streamed_asset_trace(registry: &BrokerProviderRegistry, capture: &CaptureLayer) {
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
    );
    let mut constraints = http_constraints(server.authority().to_owned(), "POST");
    constraints.asset = Some(AssetConstraints {
        attach: true,
        ..Default::default()
    });
    let uri = format!("{}/upload?part=1", server.url());
    let payload = vec![5; 100_000];
    let (piped, stdout) = fixture::piped_stdout();
    let output = registry
        .invoke(
            authorized(
                "http-probe.fetch".parse().unwrap(),
                json!({"assetMode":"stream", "references":["chat-asset:43"], "uri":uri}),
                constraints,
            ),
            None,
            with_asset(piped, 43, AssetEncoding::Identity, &payload),
        )
        .await
        .unwrap();
    assert_eq!(stdout.json(), json!({"status":200}));
    assert_eq!(output.assets.attached[0].bytes, 2);
    let request = server.request_text();
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("POST /upload?part=1 HTTP/1.1\r\n"));
    assert!(
        head.to_ascii_lowercase()
            .contains(&format!("host: {}", server.authority()))
    );
    assert!(!head.to_ascii_lowercase().contains("authorization:"));
    assert_eq!(body, STANDARD.encode(&payload));
    assert!(server.recorded().is_empty());
    server.join();
    let uploads = capture.events_where("dekopon_http_host", &[("message", "http.asset.streamed")]);
    assert_eq!(uploads.len(), 1);
    let upload = &uploads[0];
    assert_eq!(upload.parent(), Some("http.request"));
    assert_eq!(upload.field("asset.id"), Some("43"));
    assert_eq!(upload.field("asset.stored_bytes"), Some("100000"));
    assert_eq!(upload.field("asset.wire_bytes"), Some("133336"));
    assert_eq!(upload.field("outcome"), Some("complete"));
}
