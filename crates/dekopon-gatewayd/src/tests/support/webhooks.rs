use crate::tests::*;

pub(crate) fn signature_hex(secret: &[u8], body: &[u8]) -> String {
    crate::transport::webhook::hmac_sha256(secret, body)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) async fn post_signed(
    client: &reqwest::Client,
    url: String,
    secret: &[u8],
    body: Vec<u8>,
    headers: &[(&str, &str)],
) -> reqwest::Response {
    let mut request = client
        .post(url)
        .header(
            "x-hub-signature-256",
            format!("sha256={}", signature_hex(secret, &body)),
        )
        .body(body);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.send().await.expect("signed POST")
}

pub(crate) fn whatsapp_transport(
    name: &str,
    address: std::net::SocketAddr,
    api_base: &str,
    app_secret: &str,
    liveness: LivenessSettings,
) -> crate::transport::whatsapp::WhatsappTransport {
    crate::transport::whatsapp::WhatsappTransport::new(
        name.into(),
        address,
        "/wa".into(),
        "123".into(),
        "456".into(),
        "v23.0".into(),
        api_base.into(),
        app_secret.into(),
        "verify".into(),
        "access".into(),
        liveness,
    )
    .expect("WhatsApp transport builds")
}

pub(crate) async fn signed_reload_delivery(
    client: &reqwest::Client,
    address: std::net::SocketAddr,
    guid: &str,
    event: &str,
    repo: &str,
) -> reqwest::StatusCode {
    let mut claim = crate::transport::github::tests::sample(event);
    claim["repository"]["owner"]["login"] = json!("OWNER");
    claim["repository"]["name"] = json!(repo);
    let body = serde_json::to_vec(&claim).unwrap();
    post_signed(
        client,
        format!("http://{address}/webhooks/github"),
        b"secret",
        body,
        &[("x-github-delivery", guid), ("x-github-event", event)],
    )
    .await
    .status()
}

pub(crate) fn burst_collector(millis: Option<u64>) -> crate::collection::Collector {
    let mut value = json!({
        "kind": "whatsappCloudApi", "name": "dev", "appSecretEnv": "APP_SECRET",
        "verifyTokenEnv": "VERIFY_TOKEN", "accessTokenEnv": "ACCESS_TOKEN",
        "bind": "127.0.0.1:9080", "callbackPath": "/webhooks/whatsapp", "wabaId": "123",
        "phoneNumberId": "456", "graphApiVersion": "v25.0"
    });
    if let Some(millis) = millis {
        value["debounceMs"] = json!(millis);
    }
    let transport: crate::TransportConfig = serde_json::from_value(value).expect("typed transport");
    crate::collection::Collector::new(&[transport], 4)
}

pub(crate) fn burst_photo(text: &str) -> InboundMessage {
    let mut message = message(text);
    message.transport_kind = dekopon_broker_protocol::ChatTransportKind::Whatsapp;
    message.assets = vec![pending("reference.png", "image/png", 12)];
    message
}
