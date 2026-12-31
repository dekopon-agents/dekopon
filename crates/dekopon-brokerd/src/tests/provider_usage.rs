use super::*;

struct UsageProbe {
    execution: dekopon_test_support::Record,
    call: serde_json::Value,
    output: Vec<u8>,
}

async fn probe_usage(
    format: Option<&str>,
    body: &str,
    input: serde_json::Value,
    expected: dekopon_capability::InvocationOutcome,
) -> UsageProbe {
    use dekopon_broker_host::{Streams, asset::AssetInputs};
    use dekopon_test_support::{CaptureLayer, LoopbackServer};
    use tokio::io::AsyncReadExt as _;
    use tracing_subscriber::prelude::*;

    let fixture = WorkflowFixture::new();
    let server = LoopbackServer::once(format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ).as_bytes());
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.config).unwrap()).unwrap();
    document["identities"] = json!([document["identities"][1]]);
    document["identities"][0]["uid"] = json!(current_uid());
    if let Some(format) = format {
        document["http"] = json!({"usageReceipts": {"http-probe": format}});
    }
    document["assets"] = json!({"rootPath":"assets", "maxInFlightBytes": 1_048_576});
    document["capabilities"]["http-probe"]["constraints"]["http"] = json!({
        "allowedHosts":[server.authority()], "allowPlaintextLoopback":true,
        "allowedMethods":["POST"], "maxRequests":1, "maxRequestBytes":1024,
        "maxResponseBytes":1_048_576
    });
    write_config(&fixture.config, &document);
    let (candidate, report) = candidate_or_refusal(&fixture.config, crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let ready = candidate.unwrap().ready;
    let peer = &ready.identities[&current_uid()];
    let mut request = generation_invocation("usage-probe", false);
    request.capability = "http-probe.fetch".parse().unwrap();
    request.input = input;
    request.input["uri"] = json!(format!("{}/v1/probe", server.url()));
    let claim =
        dekopon_broker::Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap())
            .bound_to(request.id.clone());
    let capture = CaptureLayer::workspace();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stdout, mut reader) = tokio::net::UnixStream::pair().unwrap();
    let assets = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout: stdout.into_std().unwrap().into(),
        }),
        ..Default::default()
    };
    let mut output = Vec::new();
    let (result, read) = tokio::join!(
        ready.broker.invoke(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&claim),
            request,
            assets
        ),
        reader.read_to_end(&mut output)
    );
    read.unwrap();
    let result = result.unwrap();
    assert_eq!(result.result.outcome, expected, "{:?}", result.result);
    let wire = server.request_text();
    assert!(wire.starts_with("POST /v1/probe HTTP/1.1\r\n"));
    let headers = wire.to_ascii_lowercase();
    assert!(headers.contains(&format!("\r\nhost: {}\r\n", server.authority())));
    assert!(!headers.contains("authorization:") && !headers.contains("cookie:"));
    assert!(server.recorded().is_empty());
    server.join();
    let records = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.execution"),
            ("invocation.id", "usage-probe"),
        ],
    );
    let [execution] = records.try_into().expect("one execution");
    let calls: Vec<serde_json::Value> =
        serde_json::from_str(execution.field("http.calls").unwrap()).unwrap();
    let [call] = calls.try_into().expect("one HTTP request");
    assert_eq!(call["status"], 200);
    assert_eq!(execution.field("capability.id"), Some("http-probe.fetch"));
    assert_eq!(
        execution.field("principal"),
        document["principals"]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .map(String::as_str)
    );
    assert!(!format!("{execution:?}").contains("PRIVATE"));
    UsageProbe {
        execution,
        call,
        output,
    }
}

#[tokio::test]
async fn exa_usage_survives_truncated_probe_output() {
    let body = format!(
        r#"{{"results":[{{"text":"PRIVATE{}"}},{{}}],"costDollars":{{"total":0.007}}}}"#,
        "x".repeat(65536)
    );
    let UsageProbe {
        execution,
        call,
        output,
    } = probe_usage(
        Some("exa"),
        &body,
        json!({"method":"POST"}),
        dekopon_capability::InvocationOutcome::Succeeded,
    )
    .await;
    let value: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(value["bodyTruncated"], true);
    assert_eq!(
        call["usage"],
        json!({"resultCount": 2, "estimatedCostUsd": 0.007})
    );
    assert_eq!(execution.field("usage.result_count"), Some("2"));
    assert_eq!(execution.field("usage.estimated_cost_usd"), Some("0.007"));
    assert_eq!(execution.field("usage.input_tokens"), None);
}

#[tokio::test]
async fn image_usage_survives_a_denied_attachment_after_streaming() {
    let body = format!(
        r#"{{"data":[{{"b64_json":"PRIVATE{}"}}],"usage":{{"input_tokens":3,"output_tokens":5,"total_tokens":8,"extra":"PRIVATE"}}}}"#,
        "A".repeat(131072)
    );
    let UsageProbe {
        execution, call, ..
    } = probe_usage(
        Some("gptImage"),
        &body,
        json!({"assetMode":"stream","references":[]}),
        dekopon_capability::InvocationOutcome::Failed,
    )
    .await;
    assert_eq!(execution.field("outcome"), Some("Failed"));
    assert_eq!(execution.field("error.code"), Some("denied"));
    assert_eq!(
        call["usage"],
        json!({"inputTokens": 3, "outputTokens": 5, "totalTokens": 8})
    );
    assert_eq!(execution.field("usage.input_tokens"), Some("3"));
    assert_eq!(execution.field("usage.output_tokens"), Some("5"));
    assert_eq!(execution.field("usage.total_tokens"), Some("8"));
    assert_eq!(execution.field("usage.result_count"), None);
}

#[tokio::test]
async fn partial_image_usage_keeps_zero_and_omits_the_missing_total() {
    let UsageProbe {
        execution, call, ..
    } = probe_usage(
        Some("gptImage"),
        r#"{"usage":{"input_tokens":0,"output_tokens":42},"results":[{}]}"#,
        json!({"method":"POST"}),
        dekopon_capability::InvocationOutcome::Succeeded,
    )
    .await;
    assert_eq!(call["usage"], json!({"inputTokens":0, "outputTokens":42}));
    assert_eq!(execution.field("usage.input_tokens"), Some("0"));
    assert_eq!(execution.field("usage.output_tokens"), Some("42"));
    assert_eq!(execution.field("usage.total_tokens"), None);
    assert_eq!(execution.field("usage.result_count"), None);
}

#[tokio::test]
async fn unconfigured_or_unreadable_usage_leaves_execution_unchanged() {
    for (format, body) in [
        (
            None,
            r#"{"results":[],"costDollars":{"total":2},"usage":{"total_tokens":9}}"#,
        ),
        (Some("exa"), r#"{"text":"PRIVATE"}"#),
        (Some("gptImage"), r#"{"usage":{"input_tokens":"PRIVATE"}}"#),
        (Some("exa"), r#"{"results":[],"costDollars":"#),
    ] {
        let UsageProbe {
            execution, call, ..
        } = probe_usage(
            format,
            body,
            json!({"method":"POST"}),
            dekopon_capability::InvocationOutcome::Succeeded,
        )
        .await;
        for key in [
            "usage.result_count",
            "usage.estimated_cost_usd",
            "usage.input_tokens",
            "usage.output_tokens",
            "usage.total_tokens",
        ] {
            assert_eq!(execution.field(key), None, "{execution:?}");
        }
        assert!(call.get("usage").is_none());
    }
}
