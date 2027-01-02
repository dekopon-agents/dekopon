use super::*;
use crate::session::ConfiguredModels;
use aws_smithy_eventstream::frame::write_message_to;
use aws_smithy_types::event_stream::{Header, HeaderValue, Message};
use axum::http::StatusCode;
use dekopon_broker_protocol::{
    BrokerResponse, ProtocolVersion,
    aws::{AwsHeaders, AwsRefusal},
};
use dekopon_core::Redacted;
use dekopon_model::inference::ModelClient;
use dekopon_test_support::LoopbackServer;
use serde_json::{Value, json};

fn response(events: &[(&'static str, Value)]) -> Vec<u8> {
    let mut body = Vec::new();
    for &(kind, ref payload) in events {
        let message = Message::new(serde_json::to_vec(payload).unwrap())
            .add_header(Header::new(
                ":message-type",
                HeaderValue::String("event".into()),
            ))
            .add_header(Header::new(":event-type", HeaderValue::String(kind.into())));
        write_message_to(&message, &mut body).unwrap();
    }
    let mut wire = format!("HTTP/1.1 200 OK\r\nContent-Type: application/vnd.amazon.eventstream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).into_bytes();
    wire.extend(body);
    wire
}

fn verify_signature(headers: &BTreeMap<&str, &str>, body: &str, path: &str, region: &str) {
    use hmac::{Hmac, KeyInit as _, Mac as _};
    use sha2::{Digest, Sha256};
    fn hex(bytes: &[u8]) -> String {
        format!("{:x}", axum::body::Bytes::copy_from_slice(bytes))
    }
    let time = headers["x-amz-date"];
    let day = &time[..8];
    let session = headers["x-amz-security-token"];
    assert_eq!(session, "fixture-session");
    let host = headers["host"];
    let signed = "content-type;host;x-amz-date;x-amz-security-token";
    let canonical = format!(
        "POST\n{path}\n\ncontent-type:application/json\nhost:{host}\nx-amz-date:{time}\nx-amz-security-token:{session}\n\n{signed}\n{}",
        hex(&Sha256::digest(body))
    );
    let scope = format!("{day}/{region}/bedrock/aws4_request");
    let sign = format!(
        "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
        hex(&Sha256::digest(canonical))
    );
    let mut key = b"AWS4fixture-secret".to_vec();
    for part in scope.split('/').chain([sign.as_str()]) {
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        mac.update(part.as_bytes());
        key = mac.finalize().into_bytes().to_vec();
    }
    assert_eq!(
        headers["authorization"],
        format!(
            "AWS4-HMAC-SHA256 Credential=fixture-access/{scope}, SignedHeaders={signed}, Signature={}",
            hex(&key)
        )
    );
}

#[test]
fn configured_bedrock_agent_uses_a_tool_and_settles_both_calls_with_either_auth_method() {
    const CHILD: &str = "DEKOPON_BEDROCK_FIXTURE";
    if std::env::var_os(CHILD).is_none() {
        let home = temporary();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env_clear()
            .env(CHILD, "1")
            .env("HOME", home.path())
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_ACCESS_KEY_ID", "fixture-access")
            .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
            .env("AWS_SESSION_TOKEN", "fixture-session")
            .env("AWS_BEARER_TOKEN_BEDROCK", "fixture-bearer")
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return;
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for variable in [Some("AWS_BEARER_TOKEN_BEDROCK"), None] {
        runtime.block_on(tool_turn(variable));
    }
}

fn bedrock_config(variable: Option<&str>) -> ModelConfig {
    serde_json::from_value(json!({
        "name":"direct", "kind":"bedrock", "model":"demo.v1:0", "region":"us-west-2",
        "timeoutMs":10000, "classes":["reasoning"], "apiKeyEnv":variable
    }))
    .unwrap()
}

fn configured(
    server: &LoopbackServer,
    variable: Option<&str>,
) -> (ModelConfig, Arc<task_time::WireModels>) {
    let config = bedrock_config(variable);
    let built = ConfiguredModels::default()
        .construct_with(&config, |key| {
            assert_eq!(key, "AWS_BEARER_TOKEN_BEDROCK");
            Some("fixture-bearer".into())
        })
        .unwrap();
    let ModelClient::Bedrock(client) = Arc::into_inner(built).unwrap() else {
        panic!("expected Bedrock")
    };
    let client = ModelClient::Bedrock(client.with_loopback_endpoint(&server.url()).unwrap());
    (config, Arc::new(task_time::WireModels(Arc::new(client))))
}

fn answer_stream() -> Vec<u8> {
    response(&[
        ("messageStart", json!({"role":"assistant"})),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"text":"Tool "}}),
        ),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"text":"finished."}}),
        ),
        ("contentBlockStop", json!({"contentBlockIndex":0})),
        ("messageStop", json!({"stopReason":"end_turn"})),
        (
            "metadata",
            json!({"usage":{"inputTokens":111,"outputTokens":9,"totalTokens":120}}),
        ),
    ])
}

fn tool_stream(id: &str, name: &str, input: Value) -> Vec<u8> {
    let input = input.to_string();
    response(&[
        ("messageStart", json!({"role":"assistant"})),
        (
            "contentBlockStart",
            json!({"contentBlockIndex":0,"start":{"toolUse":{"name":name,"toolUseId":id}}}),
        ),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"toolUse":{"input":&input[..5]}}}),
        ),
        (
            "contentBlockDelta",
            json!({"contentBlockIndex":0,"delta":{"toolUse":{"input":&input[5..]}}}),
        ),
        ("contentBlockStop", json!({"contentBlockIndex":0})),
        ("messageStop", json!({"stopReason":"tool_use"})),
        (
            "metadata",
            json!({"usage":{"inputTokens":71,"outputTokens":17,"totalTokens":88}}),
        ),
    ])
}

async fn tool_turn(variable: Option<&str>) {
    let command = r#"printf 'tool-output-%s' "$AWS_BEARER_TOKEN_BEDROCK$AWS_SECRET_ACCESS_KEY$AWS_ACCESS_KEY_ID$AWS_SESSION_TOKEN""#;
    let server = LoopbackServer::sequence([
        tool_stream("call_1", "bash", json!({"command":command})),
        answer_stream(),
    ]);
    let (config, models) = configured(&server, variable);
    let directory = temporary();
    let (broker, _requests) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let runner = metered_runner(broker, models, "reviewer", 1_000_000);
    let driver = Arc::new(RecordingDriver::default());
    let route = route(config);
    let agent = route.agent.clone();
    run_session(
        Arc::clone(&runner),
        route,
        message("use the tool"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert_eq!(
        runner.metering.statuses(&agent).unwrap()[0].1.used.0,
        71 + 17 + 111 + 9
    );
    let requests = server.recorded();
    assert_eq!(requests.len(), 2);
    for (index, request) in requests.iter().enumerate() {
        let (head, body) = std::str::from_utf8(request)
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap();
        let mut lines = head.lines();
        assert_eq!(
            lines.next(),
            Some("POST /model/demo.v1%3A0/converse-stream HTTP/1.1")
        );
        let headers: BTreeMap<_, _> = lines.map(|line| line.split_once(": ").unwrap()).collect();
        assert_eq!(headers["content-type"], "application/json");
        if variable.is_some() {
            assert_eq!(headers["authorization"], "Bearer fixture-bearer");
            assert!(!headers.contains_key("x-amz-security-token"));
        } else {
            verify_signature(
                &headers,
                body,
                "/model/demo.v1%253A0/converse-stream",
                "us-west-2",
            );
        }
        for private in [
            "fixture-access",
            "fixture-secret",
            "fixture-session",
            "fixture-bearer",
        ] {
            assert!(!body.contains(private));
        }
        let payload: Value = serde_json::from_str(body).unwrap();
        assert!(payload["system"][0]["text"].is_string());
        assert!(
            payload["toolConfig"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["toolSpec"]["name"] == "bash"
                    && tool["toolSpec"]["inputSchema"]["json"]["type"] == "object")
        );
        let messages = payload["messages"].as_array().unwrap();
        assert!(messages[0].to_string().contains("use the tool"));
        if index == 1 {
            let [.., call, result] = &messages[..] else {
                panic!("missing tool exchange")
            };
            assert_eq!(call["role"], "assistant");
            assert_eq!(
                call["content"][0]["toolUse"],
                json!({"name":"bash","toolUseId":"call_1","input":{"command":command}})
            );
            assert_eq!(result["role"], "user");
            let output = &result["content"][0]["toolResult"];
            assert_eq!(output["toolUseId"], "call_1");
            assert!(
                output["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("tool-output-")
            );
        }
    }
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_keeps_room_card_instructions_stable_across_follows_and_reactions() {
    let server = LoopbackServer::serving(&answer_stream(), 4);
    let (_, models) = configured(&server, Some("AWS_BEARER_TOKEN_BEDROCK"));
    super::slack_room_journal::assert_room_card_instructions(server, models).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_replays_journaled_tool_input_as_an_object_after_restart() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let server = LoopbackServer::once(&answer_stream());
    let (config, models) = configured(&server, Some("AWS_BEARER_TOKEN_BEDROCK"));
    let route = persistent_route(config, window());
    let driver = Arc::new(RecordingDriver::default());
    let script = ModelScript::new([script_call("printf journal-output"), answer("saved")]);
    run_session(
        journaled_runner(broker.clone(), Arc::new(script), journal.path()),
        route.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    run_session(
        journaled_runner(broker, models, journal.path()),
        route,
        message("second"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["saved", "Tool finished."]);
    let request = server.request_text();
    let body: Value = serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    let blocks: Vec<_> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().unwrap())
        .collect();
    assert!(
        blocks
            .iter()
            .any(|block| block["toolUse"]["input"] == json!({"command":"printf journal-output"}))
    );
    assert!(blocks.iter().any(|block| {
        block["toolResult"]["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("journal-output"))
    }));
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_refuses_a_pdf_but_reads_csv_and_passes_the_pdf_to_a_command() {
    let server = LoopbackServer::sequence([
        tool_stream("pdf", "fetch_chat_asset", json!({"id":1})),
        tool_stream("csv", "fetch_chat_asset", json!({"id":2})),
        tool_stream("read", "bash", json!({"command":"python chat-asset:1"})),
        answer_stream(),
    ]);
    let (config, models) = configured(&server, Some("AWS_BEARER_TOKEN_BEDROCK"));
    let directory = temporary();
    let (broker, mut observed) =
        lost_task::cold_asset_broker(directory.path(), lost_task::python_responses(), |inputs| {
            let [pdf, _stdout] = inputs.try_into().unwrap();
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut fs::File::from(pdf), &mut bytes).unwrap();
            assert_eq!(bytes, b"%PDF-1.4 report-bytes");
        })
        .await;
    let mut runner = runner_with(broker, models, 4);
    Arc::get_mut(&mut runner)
        .unwrap()
        .asset_fetchers
        .insert("dev".into(), Arc::new(memory::ChatFiles));
    let mut inbound = message("Read these files");
    inbound.assets = vec![
        pending("report.pdf", "application/pdf", 21),
        pending("data.csv", "text/csv", 17),
        pending("contract.doc", "application/msword", 50),
    ];
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route(config),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert!(matches!(
        observed.recv().await.unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    let BrokerRequest::Run { word, assets, .. } = observed.recv().await.unwrap().request else {
        panic!("expected a command with the PDF")
    };
    assert_eq!(word, "python");
    assert_eq!(assets[0].id, 1);
    let requests = server.recorded();
    assert_eq!(requests.len(), 4);
    let messages = |index: usize| {
        let body = std::str::from_utf8(&requests[index])
            .unwrap()
            .split_once("\r\n\r\n")
            .unwrap()
            .1;
        let mut payload: Value = serde_json::from_str(body).unwrap();
        payload["messages"].take()
    };
    let first = messages(0);
    let inventory = first[0]["content"][0]["text"].as_str().unwrap();
    for name in ["report.pdf", "contract.doc"] {
        assert!(
            inventory.lines().any(|line| {
                line.contains(name) && line.contains("model cannot be shown documents")
            }),
            "{inventory}"
        );
    }
    let last = messages(3);
    for index in 1..=3 {
        let prompt = messages(index).to_string();
        assert!(!prompt.contains("follows in the next message"));
        assert!(!prompt.contains("[report.pdf (application/pdf)"));
    }
    let results: Vec<_> = last
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().unwrap())
        .filter_map(|block| block.get("toolResult"))
        .collect();
    assert_eq!(
        results[0]["content"][0]["text"],
        "chat-asset:1 cannot be opened: this agent's model cannot be shown documents."
    );
    assert_eq!(results[1]["content"][0]["text"], "item,price\npear,2");
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_openai_route_shows_the_pdf_unless_bedrock_can_take_over() {
    for fallback in [false, true] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([fetch_asset_call(1), answer("done")]);
        let mut runner = runner(broker, Arc::clone(&models), 4);
        Arc::get_mut(&mut runner)
            .unwrap()
            .asset_fetchers
            .insert("dev".into(), Arc::new(memory::ChatFiles));
        let mut route = persistent_route(model_config(), window());
        if fallback {
            route.failover = Some(Arc::new(crate::session::Failover::new(
                vec![route.model.clone(), bedrock_config(None).into()],
                None,
                1,
            )));
        }
        let mut inbound = message("Read the PDF");
        inbound.assets = vec![pending("report.pdf", "application/pdf", 21)];
        run_session(
            Arc::clone(&runner),
            route,
            inbound,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        if fallback {
            let prompt = models.prompt(0);
            assert!(
                prompt
                    .iter()
                    .any(|(_, text)| text.contains("cannot be shown documents"))
            );
            assert!(
                prompt
                    .iter()
                    .all(|(_, text)| !text.contains("Call fetch_chat_asset"))
            );
            assert!(tool_message(&models, 1).contains("cannot be shown documents"));
            assert!(model_files(&models, 1).is_empty());
        } else {
            assert_eq!(
                model_files(&models, 1),
                [(
                    "report.pdf".into(),
                    "application/pdf".into(),
                    b"%PDF-1.4 report-bytes".to_vec()
                )]
            );
        }
    }
}

const EXAMPLE: &str = include_str!("../../../../examples/standalone-gateways/bedrock.yaml");

async fn ask_bedrock(socket: &Path, speaker: &str, text: &str) -> Vec<Value> {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
    let post = json!({"post":{"from":speaker,"place":{"id":format!("d{speaker}")},"text":text,"files":[],"contents":false}});
    stream
        .write_all(format!("{post}\n").as_bytes())
        .await
        .unwrap();
    let mut lines = tokio::io::BufReader::new(stream).lines();
    let mut seen = Vec::new();
    while let Some(line) = lines.next_line().await.unwrap() {
        let value: Value = serde_json::from_str(&line).unwrap();
        let done = value.get("ended").is_some();
        seen.push(value);
        if done {
            break;
        }
    }
    seen
}

fn bedrock_broker(
    root: &std::path::Path,
    authority: &str,
    cert: &std::path::Path,
) -> (std::path::PathBuf, std::path::PathBuf) {
    use crate::control::tests::{RSA_FIXTURE, key_list};
    let write = |name: &str, bytes: &[u8]| {
        let path = root.join(name);
        write_source(&path, bytes);
        path
    };
    let mut secrets: Value = serde_yaml::from_str(
        &EXAMPLE
            .lines()
            .skip(1)
            .map_while(|line| line.strip_prefix("# "))
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    let source = &mut secrets[0]["source"];
    source["privateKey"] = json!(write("identity.pem", RSA_FIXTURE));
    source["jwksUri"] = json!(key_list(root));
    source["exchange"]["tokenEndpoint"] = json!(format!("https://{authority}"));
    let map = json!({"apiVersion":dekopon_brokerd::SECRET_MAP_API_VERSION,"mapRevision":"example","secrets":secrets});
    let socket = root.join("broker.sock");
    let broker = json!({
        "apiVersion":dekopon_brokerd::CONFIG_API_VERSION,"socketPath":socket,
        "policiesPath":write("policies.cedar",br#"@id("allow-prompt") permit(principal,action == Dekopon::Action::"agent.prompt",resource);
        @id("upper") permit(principal,action == Dekopon::Action::"cli-probe.upper",resource);"#),
        "providers":[private_provider(root,"cli-probe-provider.wasm")],
        "identities":[{"uid":crate::current_uid(),"principal":"dekopon-gatewayd","actor":{"type":"service","principal":"dekopon-gatewayd"},"attestor":{"namespaces":["drn:fauxlack:*:acme:*"]}}],
        "principals":{
            "alice":{"subjects":["drn:fauxlack:user:acme:ualice"]},
            "bob":{"subjects":["drn:fauxlack:user:acme:ubob"]}
        },
        "http":{"nonPublicHttps":[authority],"extraCABundles":[cert]},
        "capabilities":{"cli-probe":{"constraints":{"timeoutMs":30000},"capabilities":{"cli-probe.upper":{}}}},
        "secretMapPath":write("map.json",map.to_string().as_bytes())
    });
    (write("broker.json", broker.to_string().as_bytes()), socket)
}

fn verify_example_post(wire: &[u8]) -> &str {
    let (head, body) = std::str::from_utf8(wire)
        .unwrap()
        .split_once("\r\n\r\n")
        .unwrap();
    let mut lines = head.lines();
    let path = "/model/us.anthropic.claude-sonnet-4-5-20250929-v1%3A0/converse-stream";
    assert_eq!(lines.next().unwrap(), format!("POST {path} HTTP/1.1"));
    let headers = lines
        .map(|line| line.split_once(": ").unwrap())
        .collect::<BTreeMap<_, _>>();
    assert_eq!(headers["host"], "bedrock-runtime.us-east-1.amazonaws.com");
    verify_signature(&headers, body, &path.replace('%', "%25"), "us-east-1");
    assert!(!body.contains("fixture-session") && !body.contains("fixture-secret"));
    body
}

fn verify_bedrock_requests(server: &LoopbackServer) {
    let requests = server.recorded();
    assert_eq!(requests.len(), 5);
    for (i, wire) in requests.iter().enumerate() {
        let body = verify_example_post(wire);
        assert_eq!(body.contains("after throttling"), i == 3);
        if i == 1 {
            assert!(body.contains("HELLO"), "{body}");
        }
    }
}

fn web_identity_claims(body: &str) -> Value {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let fields = reqwest::Url::parse(&format!("https://example.com/?{body}"))
        .unwrap()
        .query_pairs()
        .into_owned()
        .collect::<BTreeMap<_, _>>();
    assert_eq!(fields["Action"], "AssumeRoleWithWebIdentity");
    assert_eq!(fields["DurationSeconds"], "900");
    assert_eq!(
        fields["RoleArn"],
        "arn:aws:iam::123456789012:role/Inference"
    );
    let payload = fields["WebIdentityToken"].split('.').nth(1).unwrap();
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap()
}

fn throttling_sts(send: mpsc::Sender<Value>, status: StatusCode, error: String) -> axum::Router {
    let throttle = Arc::new(AtomicBool::new(true));
    let handle = move |body: String| {
        let throttle = Arc::clone(&throttle);
        let error = error.clone();
        let send = send.clone();
        async move {
            let claims = web_identity_claims(&body);
            let limited =
                claims["sub"] == "drn:principal:bob" && throttle.swap(false, Ordering::Relaxed);
            send.send(claims).await.unwrap();
            if limited {
                return (status, error);
            }
            (
                StatusCode::OK,
                "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>fixture-access</AccessKeyId><SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>fixture-session</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".into(),
            )
        }
    };
    axum::Router::new().route("/", axum::routing::post(handle))
}

async fn start_signer(
    root: &Path,
    app: axum::Router,
) -> (ResolvedBroker, String, impl Future<Output = ()>) {
    use dekopon_model_proxy::tls::{Listener, server_only_config};
    use dekopon_test_support::shutdown_on;
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = root.join("cert.pem");
    write_source(&cert, tls.cert.pem());
    let key = root.join("key.pem");
    write_source(&key, tls.signing_key.serialize_pem());
    let listener = Listener::bind_server(
        "127.0.0.1:0".parse().unwrap(),
        server_only_config(&cert, &key).unwrap(),
    )
    .await
    .unwrap();
    let authority = format!("localhost:{}", listener.local_addr().unwrap().port());
    let (stop_sts, stopped) = tokio::sync::oneshot::channel();
    let sts = tokio::spawn(listener.serve(app, 4, shutdown_on(stopped)));
    let (document, socket) = bedrock_broker(root, &authority, &cert);
    let (stop_broker, stopped) = tokio::sync::oneshot::channel();
    let paths = dekopon_brokerd::ConfigPaths {
        broker: document,
        gateway: Some(root.join("gateway.yaml")),
    };
    let (client, broker) = serve_chat_broker(paths, socket, stopped).await;
    (client, authority, async move {
        stop_broker.send(()).unwrap();
        broker.await.unwrap();
        stop_sts.send(()).unwrap();
        sts.await.unwrap();
    })
}

#[tokio::test]
async fn bedrock_example_signs_tool_turns_and_renews_only_after_expiry() {
    use dekopon_test_support::{CaptureLayer, shutdown_on};
    use tracing_subscriber::prelude::*;
    dekopon_test_support::supply_worker();
    let capture = CaptureLayer::new();
    let _capture =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let write = |name: &str, bytes: &[u8]| {
        let path = root.join(name);
        write_source(&path, bytes);
        path
    };
    let (send, mut trades) = mpsc::channel(8);
    let app = throttling_sts(send, StatusCode::TOO_MANY_REQUESTS, "slow down".into());
    write(
        "catalog.yaml",
        include_bytes!("../../../../examples/native-readonly/catalog.yaml"),
    );
    let yaml = EXAMPLE
        .replace("users:", "users:\n        - {id: ubob, name: bob}")
        .replace(
            "directMessages:",
            "directMessages:\n        - {id: dbob, members: [ubob, udekopon]}",
        )
        .replace("/home/you/dekopon", root.to_str().unwrap())
        .replace(
            "serverUid: 501",
            &format!("serverUid: {}", crate::current_uid()),
        );
    let path = write("gateway.yaml", yaml.as_bytes());
    let (_, authority, shutdown) = start_signer(&root, app).await;
    let server = LoopbackServer::sequence([
        tool_stream(
            "call",
            "bash",
            json!({"command":"probe upper --text hello"}),
        ),
        answer_stream(),
        answer_stream(),
        answer_stream(),
        super::failover::response(403, json!({"message":"refused fixture-session"})),
    ]);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let gateway = tokio::spawn(crate::session::BEDROCK_LOOPBACK.scope(
        server.url(),
        crate::run(
            path,
            futures_util::stream::once(shutdown_on(stopped)),
            Duration::ZERO,
            32,
        ),
    ));
    let chat = root.join("fauxlack.sock");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !chat.exists() {
            if gateway.is_finished() {
                panic!("gateway failed to start")
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    for (speaker, text) in [
        ("alice", "shout hello"),
        ("alice", "once more"),
        ("bob", "after throttling"),
    ] {
        let reply =
            tokio::time::timeout(Duration::from_secs(30), ask_bedrock(&chat, speaker, text))
                .await
                .unwrap();
        assert!(
            reply
                .iter()
                .any(|line| line["message"]["text"] == "Tool finished."),
            "{reply:?}"
        );
        if speaker == "bob" {
            assert_eq!(trades.try_recv().unwrap()["sub"], "drn:principal:bob");
        }
        let claims = trades.try_recv().unwrap();
        assert_eq!(claims["sub"], format!("drn:principal:{speaker}"));
        assert_eq!(claims["act"]["sub"], "drn:agent:starter");
        assert_eq!(claims["aud"], format!("https://{authority}"));
        assert!(trades.try_recv().is_err());
        if text == "shout hello" {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(901)).await;
            tokio::time::resume();
        }
    }
    let denial = tokio::time::timeout(
        Duration::from_secs(30),
        ask_bedrock(&chat, "alice", "denied"),
    )
    .await
    .unwrap();
    assert!(
        denial
            .iter()
            .any(|line| line["message"]["text"] == crate::session::MODEL_AUTHENTICATION_REPLY),
        "{denial:?}"
    );
    assert!(!format!("{denial:?}").contains("fixture-session"));
    assert!(trades.try_recv().is_err());
    stop.send(()).unwrap();
    gateway.await.unwrap().unwrap();
    shutdown.await;
    verify_bedrock_requests(&server);
    server.join();
    let logs = capture.text();
    assert!(logs.contains("broker.aws.sign"));
    for secret in ["fixture-secret", "fixture-session"] {
        assert!(!logs.contains(secret));
    }
}

#[tokio::test]
async fn bedrock_retries_only_temporary_sts_bad_requests_before_sending_the_prompt() {
    const MARKER: &str = "private-sts-message";
    let (capture, _guard) = capture_spans();
    for (code, expected) in [
        ("Throttling", AwsRefusal::Unavailable),
        ("ThrottlingException", AwsRefusal::Unavailable),
        ("IDPCommunicationError", AwsRefusal::Unavailable),
        ("InvalidIdentityToken", AwsRefusal::Refused),
        ("Unknown", AwsRefusal::Refused),
        ("Throttling</Code", AwsRefusal::Refused),
    ] {
        capture.clear();
        let error = format!(
            r#"<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Type>Sender</Type><Code>{code}</Code><Message>Throttling {MARKER}</Message></Error><RequestId>example</RequestId></ErrorResponse>"#
        );
        let directory = temporary();
        let (send, trades) = mpsc::channel(8);
        let app = throttling_sts(send, StatusCode::BAD_REQUEST, error);
        let root = directory.path().canonicalize().unwrap();
        write_source(root.join("gateway.yaml"), EXAMPLE.as_bytes());
        let (broker, _, shutdown) = start_signer(&root, app).await;
        let server = LoopbackServer::until_stopped(&answer_stream());
        let models = crate::session::BEDROCK_LOOPBACK
            .sync_scope(server.url(), || ConfiguredModels::new(&broker).unwrap());
        let runner = metered_runner(broker, Arc::new(models), "starter", 1_000_000);
        let mut model = serde_yaml::from_str::<Value>(EXAMPLE).unwrap()["models"]["bedrock"].take();
        model["name"] = json!("primary");
        let mut route = route(serde_json::from_value(model).unwrap());
        route.agent = "starter".parse().unwrap();
        let backup: ModelConfig = serde_json::from_value(json!({
            "kind":"openaiCompatible","name":"backup","model":"second","endpoint":server.url(),"timeoutMs":30000
        })).unwrap();
        route.failover = Some(Arc::new(crate::session::Failover::new(
            vec![route.model.clone(), backup.into()],
            None,
            1,
        )));
        let driver = Arc::new(RecordingDriver::default());
        let mut inbound = message("test login");
        inbound.subject =
            dekopon_core::AttestedSubject::one("drn:fauxlack:user:acme:ubob".parse().unwrap())
                .unwrap();
        super::failover::turn(
            &runner,
            &route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        shutdown.await;
        let requests = server.stop();
        let used = runner.metering.statuses(&route.agent).unwrap()[0].1.used.0;
        assert!(
            capture
                .records()
                .iter()
                .any(|record| record.field("error.cause") == Some(expected.advice())),
            "{code}"
        );
        assert!(capture.events_text().contains("broker.aws.exchange.failed"));
        assert!(!capture.text().contains(MARKER));
        if expected == AwsRefusal::Unavailable {
            assert_eq!(trades.len(), 2);
            assert_eq!(requests.len(), 1);
            assert!(verify_example_post(&requests[0]).contains("test login"));
            assert_eq!(driver.replies(), ["Tool finished."]);
            assert_eq!(used, 120);
        } else {
            assert_eq!(trades.len(), 1);
            assert!(requests.is_empty());
            assert_eq!(driver.replies(), [AwsRefusal::Refused.advice()]);
            assert_eq!(used, 0);
        }
    }
}

fn signed_model() -> ModelConfig {
    serde_json::from_value(json!({"name":"profile","kind":"bedrock","region":"us-west-2","model":"profile/demo:0","login":"drn:secret:example/inference","timeoutMs":30000,"classes":["reasoning"]})).unwrap()
}

fn signing_runner(broker: ResolvedBroker) -> Arc<SessionRunner> {
    let models = ConfiguredModels::new(&broker).unwrap();
    runner_with(broker, Arc::new(models), 1)
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_ends_a_bedrock_turn_while_the_broker_is_signing() {
    let directory = temporary();
    let (broker, reached, release) = parked_broker(
        directory.path(),
        vec![probe_listing()],
        ResponseEnvelope::error("late", "stopped"),
    )
    .await;
    let runner = signing_runner(broker);
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(signed_model()),
        message("stop"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(Duration::from_secs(5), reached.notified())
        .await
        .unwrap();
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::StopReply))
            .running,
        CancelOutcome::Cancelled
    );
    tokio::time::timeout(Duration::from_secs(5), session)
        .await
        .unwrap()
        .unwrap();
    release.notify_one();
    assert!(
        driver
            .replies()
            .contains(&crate::session::STOPPED_REPLY.to_owned())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bedrock_retry_signs_the_exact_profile_path_again_and_explains_a_refusal() {
    use sha2::{Digest, Sha256};
    let directory = temporary();
    let (broker, mut seen) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            signature(),
            signing_response(Err(AwsRefusal::Path)),
        ],
    )
    .await;
    let first = LoopbackServer::once(&super::failover::response(402, json!({})));
    let mut route = route(serde_json::from_value(json!({
        "kind":"openaiCompatible","name":"first","model":"first","endpoint":first.url(),"timeoutMs":30000
    })).unwrap());
    route.failover = Some(Arc::new(crate::session::Failover::new(
        vec![route.model.clone(), signed_model().into()],
        None,
        1,
    )));
    let server = LoopbackServer::once(&super::failover::response(503, json!({})));
    let runner =
        crate::session::BEDROCK_LOOPBACK.sync_scope(server.url(), || signing_runner(broker));
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route,
        message("input canary"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    first.join();
    assert_eq!(driver.replies(), [AwsRefusal::Path.advice()]);
    let wire = server.request_text();
    let (head, body) = wire.split_once("\r\n\r\n").unwrap();
    let BrokerRequest::Capabilities {
        attestation: Some(caller),
        ..
    } = seen.recv().await.unwrap().request
    else {
        panic!("expected caller")
    };
    for _ in 0..2 {
        let request = seen.recv().await.unwrap().request;
        assert!(
            !serde_json::to_string(&request)
                .unwrap()
                .contains("input canary")
        );
        let BrokerRequest::SignAwsPost {
            attestation,
            target,
            sha256,
            ..
        } = request
        else {
            panic!("expected signing")
        };
        assert_eq!(attestation, caller);
        assert_eq!(target.path, "/model/profile%2Fdemo%3A0/converse-stream");
        assert!(head.starts_with(&format!("POST {} HTTP/1.1", target.path)));
        assert_eq!(sha256, <[u8; 32]>::from(Sha256::digest(body)));
    }
    server.join();
}

fn signing_response(result: Result<AwsHeaders, AwsRefusal>) -> ResponseEnvelope {
    ResponseEnvelope {
        api_version: ProtocolVersion::V1Alpha2,
        response: BrokerResponse::AwsPost(result),
    }
}

fn signature() -> ResponseEnvelope {
    signing_response(Ok(AwsHeaders {
        authorization: Redacted::new("fixture-authorization".into()),
        session: Redacted::new("fixture-session".into()),
        date: "20261201T000000Z".into(),
    }))
}

#[tokio::test]
async fn bedrock_waits_out_a_broker_restart_after_a_tool_without_spending_a_model_retry() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, reached, release) = parked_broker(
        directory.path(),
        vec![probe_listing(), signature()],
        rendered("saved tool result", "", 0),
    )
    .await;
    let socket = broker.socket_path.clone();
    let server = LoopbackServer::sequence([
        tool_stream(
            "call",
            "bash",
            json!({"command":"probe upper --text hello"}),
        ),
        answer_stream(),
    ]);
    let runner =
        crate::session::BEDROCK_LOOPBACK.sync_scope(server.url(), || signing_runner(broker));
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        runner,
        route(signed_model()),
        message("use the tool"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(Duration::from_secs(5), reached.notified())
        .await
        .unwrap();
    fs::remove_file(socket).unwrap();
    release.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (_, mut seen) = stub_broker(directory.path(), vec![signature()]).await;
    tokio::time::timeout(Duration::from_secs(5), session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert!(matches!(
        seen.try_recv().unwrap().request,
        BrokerRequest::SignAwsPost { .. }
    ));
    assert!(
        capture
            .events_where("dekopon_model", &[("message", "model.retry.wait")])
            .is_empty()
    );
    let requests = server.recorded();
    assert_eq!(requests.len(), 2);
    assert!(
        std::str::from_utf8(&requests[1])
            .unwrap()
            .contains("saved tool result")
    );
    server.join();
}

#[tokio::test]
async fn temporary_signing_failures_retry_then_switch_models_without_spending_tokens() {
    let directory = temporary();
    let (broker, mut seen) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            signing_response(Err(AwsRefusal::Timeout)),
            ResponseEnvelope::error(dekopon_broker_protocol::ERROR_CAPACITY_EXHAUSTED, "busy"),
            signing_response(Err(AwsRefusal::Unavailable)),
            signature(),
        ],
    )
    .await;
    let server = LoopbackServer::once(&answer_stream());
    let models = crate::session::BEDROCK_LOOPBACK
        .sync_scope(server.url(), || ConfiguredModels::new(&broker).unwrap());
    let runner = metered_runner(broker, Arc::new(models), "reviewer", 1_000_000);
    let mut route = route(signed_model());
    let backup: ModelConfig = serde_json::from_value(json!({"name":"backup","kind":"bedrock","region":"us-west-2","model":"second","login":"drn:secret:example/inference","timeoutMs":30000})).unwrap();
    route.failover = Some(Arc::new(crate::session::Failover::new(
        vec![route.model.clone(), backup.into()],
        None,
        1,
    )));
    let driver = Arc::new(RecordingDriver::default());
    super::failover::turn(
        &runner,
        &route,
        message("attempt"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["Tool finished."]);
    assert_eq!(
        runner.metering.statuses(&route.agent).unwrap()[0].1.used.0,
        120
    );
    assert!(matches!(
        seen.try_recv().unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    for id in [
        "profile%2Fdemo%3A0",
        "profile%2Fdemo%3A0",
        "profile%2Fdemo%3A0",
        "second",
    ] {
        let BrokerRequest::SignAwsPost { target, .. } = seen.try_recv().unwrap().request else {
            panic!("expected signing")
        };
        assert_eq!(target.path, format!("/model/{id}/converse-stream"));
    }
    assert!(
        server
            .request_text()
            .starts_with("POST /model/second/converse-stream ")
    );
    server.join();
}

#[tokio::test]
async fn bedrock_scrubs_reflected_signing_headers_from_the_returned_error() {
    let directory = temporary();
    let (broker, _seen) = stub_broker(directory.path(), vec![signature()]).await;
    let server = LoopbackServer::once(&super::failover::response(
        403,
        json!({"message":"refused fixture-session fixture-authorization"}),
    ));
    let models = crate::session::BEDROCK_LOOPBACK
        .sync_scope(server.url(), || ConfiguredModels::new(&broker).unwrap());
    let claim = Attestation::for_subject(message("hello").subject, "reviewer".parse().unwrap());
    let (_stop, cancel) = tokio::sync::watch::channel(false);
    let client = models
        .build_for(
            &Arc::new(signed_model()),
            tokio::runtime::Handle::current(),
            cancel,
            Some(&claim),
        )
        .unwrap();
    let failure = tokio::task::spawn_blocking(move || {
        client
            .complete(
                &[ModelMessage::user("hello")],
                &[],
                &CompletionOptions::default(),
                &mut |_| ControlFlow::Continue(()),
            )
            .unwrap_err()
    })
    .await
    .unwrap();
    assert!(matches!(
        failure,
        InferenceError::Authentication(dekopon_model::error::AuthError::Provider(_))
    ));
    let report = format!("{failure:?} {failure}");
    assert!(report.contains("refused"));
    assert!(!report.contains("fixture-session"));
    assert!(!report.contains("fixture-authorization"));
    server.join();
}
