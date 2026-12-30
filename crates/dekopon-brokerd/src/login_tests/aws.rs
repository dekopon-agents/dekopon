use dekopon_broker_protocol::{
    TraceParent,
    aws::{AwsRefusal, AwsTarget},
};
use std::{collections::BTreeMap, time::Duration};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::hex;
use ring::{hmac, signature};
use sha2::{Digest, Sha256};
use tracing::instrument::WithSubscriber as _;

use super::*;

const ROLE: &str = "arn:aws:iam::123456789012:role/ReadReports";
pub(crate) const ACCESS: &str = "example-access-id";
pub(crate) const SECRET: &str = "example-signing-material";

fn deployment(tls: &TestTls, service: &Service, endpoint: &str) -> Deployment {
    let mut deployment = Deployment::new(tls, &[&service.authority]);
    deployment.document["capabilities"]["http-probe"]["constraints"]["http"]["allowedMethods"] =
        json!(["GET", "POST", "DELETE"]);
    deployment.login(LOGIN_A, "service-a", &[FETCH, PURGE], &service.authority);
    deployment.list("http-probe", json!([LOGIN_A]));
    deployment.sign_first_login(endpoint);
    deployment.secrets[0]["source"]["exchange"] = json!({
        "tokenEndpoint": format!("{endpoint}/sts"), "roleArn": ROLE
    });
    let binding = &mut deployment.secrets[0]["bindings"][0];
    binding["sink"] = json!("awsSigV4");
    binding["allowedMethods"] = json!(["GET", "POST"]);
    binding["allowedPaths"] = json!([{"match":"segmentPrefix","path":"/items"}]);
    binding["allowQuery"] = json!(true);
    deployment.policies.push_str(
        r#"
@id("only-signed")
forbid(principal, action == Dekopon::Action::"secret.use", resource)
unless { context.sink == "awsSigV4" };
"#,
    );
    deployment
}

fn proposal(service: &str, region: &str) -> SecretUseProposal {
    SecretUseProposal::AwsSigV4 {
        secret: LOGIN_A.parse().unwrap(),
        service: service.into(),
        region: region.into(),
    }
}

fn session_token(value: &str) -> String {
    value.repeat(64)
}

fn credentials(session: &str) -> String {
    let session = session_token(session);
    format!(
        r#"<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
    <AssumeRoleWithWebIdentityResult><Credentials>
    <AccessKeyId>{ACCESS}</AccessKeyId><SecretAccessKey>{SECRET}</SecretAccessKey>
    <SessionToken>{session}</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration>
    </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"#
    )
}

fn verify_trade(sts: &TokenApi) -> String {
    let request = String::from_utf8(sts.requests.try_recv().unwrap()).unwrap();
    let (headers, body) = request.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("POST /sts HTTP/1.1\r\n"));
    assert!(headers.contains("content-type: application/x-www-form-urlencoded"));
    assert!(Heard::parse(headers).authorization.is_none());
    let mut fields = url::form_urlencoded::parse(body.as_bytes())
        .into_owned()
        .collect::<BTreeMap<_, _>>();
    let token = fields.remove("WebIdentityToken").unwrap();
    assert_eq!(
        json!(fields),
        json!({
            "Action":"AssumeRoleWithWebIdentity", "Version":"2011-06-15", "DurationSeconds":"900",
            "RoleArn":ROLE, "RoleSessionName":"dekopon"
        })
    );
    let (message, signed) = token.rsplit_once('.').unwrap();
    let (header, claims) = message.split_once('.').unwrap();
    let decode = |value: &str| URL_SAFE_NO_PAD.decode(value).unwrap();
    let (kid, keys) = crate::secrets::signed_jwt_tests::published();
    let key = &keys["keys"][0];
    signature::RsaPublicKeyComponents {
        n: decode(key["n"].as_str().unwrap()),
        e: decode(key["e"].as_str().unwrap()),
    }
    .verify(
        &signature::RSA_PKCS1_2048_8192_SHA256,
        message.as_bytes(),
        &decode(signed),
    )
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&decode(header)).unwrap(),
        json!({"kid":kid,"alg":"RS256","typ":"JWT"})
    );
    let claims: Value = serde_json::from_slice(&decode(claims)).unwrap();
    assert_eq!(claims["aud"], sts.endpoint);
    assert_eq!(claims["iss"], "https://issuer.example");
    assert_eq!(claims["operation"], "api.access");
    assert_eq!(claims["sub"], "drn:principal:alice");
    assert_eq!(claims["act"]["sub"], "drn:agent:reader");
    token
}

impl Service {
    fn verify_request(
        &self,
        session: &str,
        subjects: &[String],
        service: &str,
        region: &str,
    ) -> String {
        let wire = String::from_utf8(self.api.requests.try_recv().unwrap()).unwrap();
        assert!(!wire.contains(SECRET) && subjects.iter().all(|jwt| !wire.contains(jwt)));
        let (head, body) = wire.split_once("\r\n\r\n").unwrap();
        let mut lines = head.lines();
        let path = if service == "s3" {
            "/items/date%3D2026-12-01/a%2Bb%20c"
        } else {
            "/items/folder/a%20b"
        };
        assert_eq!(
            lines.next().unwrap(),
            format!("POST {path}?z=last&a=first HTTP/1.1")
        );
        assert_eq!(body, "Action=List&Limit=1");
        let headers = lines
            .map(|line| line.split_once(": ").unwrap())
            .collect::<BTreeMap<_, _>>();
        assert_eq!(headers["host"], self.authority);
        assert!(headers["user-agent"].starts_with("probe dekopon/"));
        assert_eq!(headers["x-amzn-trace-id"], "trace");
        assert_eq!(headers["x-amz-target"], "example.List");
        assert!(headers["x-amz-security-token"] == session_token(session));
        let (key, names) = if service == "s3" {
            assert_eq!(headers["x-amz-content-sha256"], hex(&Sha256::digest(body)));
            (
                path,
                "host;user-agent;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target;x-amzn-trace-id",
            )
        } else {
            (
                "/items/folder/a%2520b",
                "host;user-agent;x-amz-date;x-amz-security-token;x-amz-target;x-amzn-trace-id",
            )
        };
        verify_post(
            &headers,
            body,
            (key, "a=first&z=last"),
            names,
            service,
            region,
        )
    }
}

pub(crate) fn verify_post(
    headers: &BTreeMap<&str, &str>,
    body: &str,
    (path, query): (&str, &str),
    names: &str,
    service: &str,
    region: &str,
) -> String {
    let hash = |text: &str| hex(&Sha256::digest(text));
    let payload = hash(body);
    let canonical = names
        .split(';')
        .map(|name| format!("{name}:{}\n", headers[name]))
        .collect::<String>();
    let request = format!("POST\n{path}\n{query}\n{canonical}\n{names}\n{payload}");
    let time = headers["x-amz-date"];
    let date = &time[..8];
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{}", hash(&request));
    let mut key = format!("AWS4{SECRET}").into_bytes();
    for part in scope.split('/').chain([string.as_str()]) {
        key = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &key), part.as_bytes())
            .as_ref()
            .to_vec();
    }
    let signature = hex(&key);
    assert!(
        headers["authorization"]
            == format!(
                "AWS4-HMAC-SHA256 Credential={ACCESS}/{scope}, SignedHeaders={names}, Signature={signature}"
            )
    );
    signature
}

#[tokio::test]
async fn the_broker_signs_the_final_s3_request_and_renews_expired_credentials() {
    let tls = TestTls::new();
    let other = Service::ok(&tls, 1);
    let redirect = format!(
        "HTTP/1.1 307 Temporary Redirect\r\nLocation: https://{}/items\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        other.authority
    );
    let service = Service::answering(
        &tls,
        vec![
            response("200 OK", "{}"),
            response("200 OK", "{}"),
            redirect.into_bytes(),
            response("200 OK", &session_token(TOKEN_B)),
        ],
    );
    let expiry =
        humantime::format_rfc3339_seconds(std::time::SystemTime::now() + Duration::from_secs(120));
    let sts = TokenApi::serving(
        &tls,
        vec![
            response(
                "200 OK",
                &credentials(TOKEN_A).replace("2099-01-01T00:00:00Z", &expiry.to_string()),
            ),
            response("200 OK", &credentials(TOKEN_B)),
        ],
    );
    let deployment = deployment(&tls, &service, &sts.endpoint);
    let broker = deployment.serving().await;
    let capture = CaptureLayer::new();
    let mut subjects = Vec::new();
    for (index, session) in [TOKEN_A, TOKEN_A, TOKEN_B, TOKEN_B].into_iter().enumerate() {
        if index == 2 {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(121)).await;
            tokio::time::resume();
        }
        let (name, region, path) = if index == 1 {
            ("execute-api", "eu-west-1", "/items/folder/a%20b")
        } else {
            ("s3", "us-east-1", "/items/date=2026-12-01/a+b%20c")
        };
        let input = json!({"method":"POST","uri":format!("https://{}{path}?z=last&a=first", service.authority),
            "headers":[{"name":"User-Agent","value":"probe"},{"name":"x-amzn-trace-id","value":"trace"},{"name":"X-Amz-Target","value":"example.List"}],
            "body":"Action=List&Limit=1"});
        let (result, printed) = run_proposal(
            &broker.active(),
            FETCH,
            input,
            Some(proposal(name, region)),
            chat_claim(),
        )
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
        assert_eq!(
            result.result.outcome,
            if index == 3 { Denied } else { Succeeded },
            "{index} {:?} {:?}",
            result.result.error,
            result.result.detail
        );
        if index == 0 || index == 2 {
            subjects.push(verify_trade(&sts));
        }
        assert!(sts.requests.try_recv().is_err());
        let signature = service.verify_request(session, &subjects, name, region);
        let visible = format!("{:?}{printed}{}", result.result, capture.text());
        assert!(
            [ACCESS, SECRET, TOKEN_A, TOKEN_B, &signature]
                .into_iter()
                .all(|value| !visible.contains(value))
        );
        assert!(subjects.iter().all(|jwt| !visible.contains(jwt)));
        if index == 2 {
            assert_eq!(
                serde_json::from_str::<Value>(&printed).unwrap()["status"],
                307
            );
        }
    }
    assert!(capture.text().contains("broker.credential.exchange"));
    assert!(other.api.requests.try_recv().is_err());
    assert!(service.api.requests.try_recv().is_err());
}

#[tokio::test]
async fn the_login_and_every_request_boundary_are_checked_before_sts() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let other = Service::ok(&tls, 1);
    let sts = TokenApi::serving(&tls, vec![response("200 OK", &credentials(TOKEN_A))]);
    let mut deployment = deployment(&tls, &service, &sts.endpoint);
    deployment.document["capabilities"]["http-probe"]["constraints"]["http"]["allowedHosts"] =
        json!([service.authority, other.authority]);
    deployment.document["agents"]["other"] = json!({"credentials":{}});
    deployment.policies.push_str(r#"
@id("blocked-key") forbid(principal, action == Dekopon::Action::"http-probe.fetch", resource)
when { context has request }
when { context.request.url.path == "/items/date=private/a+b" };
@id("other-prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"other");
@id("other-command") permit(principal, action == Dekopon::Action::"http-probe.fetch", resource) when { context.agent == "other" };
"#);
    let broker = deployment.serving().await;
    let uri = format!("https://{}/items", service.authority);
    let unnamed = run(&broker.active(), FETCH, json!({"uri":uri}), None)
        .await
        .0;
    assert_eq!(unnamed.result.outcome, Denied);
    assert_eq!(
        unnamed.result.detail.unwrap().message,
        format!("name a login with --secret: {LOGIN_A}")
    );
    let oversized = run_proposal(
        &broker.active(),
        FETCH,
        json!({"uri":format!("{uri}/{}", "$".repeat(1500))}),
        Some(proposal("s3", "us-east-1")),
        chat_claim(),
    )
    .await
    .0;
    assert_eq!(oversized.result.error.as_deref(), Some("byte-limit"));
    let other_agent = Attestation {
        agent: "other".parse().unwrap(),
        ..chat_claim()
    };
    let call = async |input, claim| {
        run_proposal(
            &broker.active(),
            FETCH,
            input,
            Some(proposal("s3", "us-east-1")),
            claim,
        )
        .await
        .0
        .result
        .outcome
    };
    assert_eq!(call(json!({"uri":uri}), other_agent).await, Denied);
    for input in [
        json!({"uri":format!("https://{}/items",other.authority)}),
        json!({"uri":format!("{uri}-outside")}),
        json!({"uri":format!("{uri}/%2e%2e/items")}),
        json!({"uri":format!("{uri}=outside/a+b%20c")}),
        json!({"uri":format!("{uri}/date=private/a+b")}),
        json!({"uri":format!("{uri}/file%24")}),
        json!({"uri":format!("{uri}/a%2Fb")}),
        json!({"uri":format!("{uri}/../items")}),
        json!({"uri":format!("{uri}//file")}),
        json!({"uri":uri,"method":"DELETE"}),
    ] {
        assert_eq!(call(input.clone(), chat_claim()).await, Denied, "{input}");
    }
    for name in [
        "Authorization",
        "X-AmZ-Date",
        "X-Amz-Security-Token",
        "X-Amz-Content-Sha256",
        "X-Amz-Signature",
    ] {
        let input = json!({"uri":uri,"headers":[{"name":name,"value":"forged"}]});
        assert_eq!(call(input, chat_claim()).await, Failed, "{name}");
    }
    for server in [&sts, &service.api, &other.api] {
        assert!(server.requests.try_recv().is_err());
    }
}

#[tokio::test]
async fn sts_refusals_and_incomplete_credentials_never_reach_the_service_or_leak() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let xml = credentials(TOKEN_A);
    let mut responses = vec![response("403 Forbidden", &xml)];
    let mut causes = vec!["the token endpoint returned HTTP 403 Forbidden".to_owned()];
    for (field, value) in [
        ("AccessKeyId", ACCESS),
        ("SecretAccessKey", SECRET),
        ("SessionToken", TOKEN_A),
        ("Expiration", "2099-01-01T00:00:00Z"),
    ] {
        responses.push(response("200 OK", &xml.replace(value, "")));
        causes.push(format!("STS returned no {field}"));
    }
    responses.push(response("200 OK", &xml.replace("2099-", "2000-")));
    causes.push("STS returned expired credentials".into());
    let sts = TokenApi::serving(&tls, responses);
    let deployment = deployment(&tls, &service, &sts.endpoint);
    let broker = deployment.serving().await;
    let capture = CaptureLayer::new();
    for cause in causes {
        let (result, printed) = run_proposal(
            &broker.active(),
            FETCH,
            json!({"uri":format!("https://{}/items",service.authority)}),
            Some(proposal("s3", "us-east-1")),
            chat_claim(),
        )
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
        let subject = verify_trade(&sts);
        let visible = format!("{:?}{printed}{}", result.result, capture.text());
        assert!(
            [ACCESS, SECRET, TOKEN_A, &subject]
                .into_iter()
                .all(|value| !visible.contains(value))
        );
        assert_eq!(result.result.outcome, Failed);
        assert_eq!(
            result.result.detail.unwrap().message,
            format!("{LOGIN_A}: {cause}. Ask the operator to check this login.")
        );
    }
    assert!(service.api.requests.try_recv().is_err());
}

#[tokio::test]
async fn an_sts_timeout_is_retryable_and_never_sends_the_service_request() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut deployment = deployment(
        &tls,
        &service,
        &format!("https://{}", listener.local_addr().unwrap()),
    );
    let target = gateway_target(&mut deployment, &service);
    let broker = deployment.serving().await;
    let candidate = broker.active();
    let call = run_proposal(
        &candidate,
        FETCH,
        json!({"uri":format!("https://{}/items",service.authority)}),
        Some(proposal("s3", "us-east-1")),
        chat_claim(),
    );
    tokio::pin!(call);
    let (_socket, _) = tokio::select! {
        socket = listener.accept() => socket.unwrap(),
        _ = &mut call => panic!("exchange never started"),
    };
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    let result = call.await.0.result;
    assert_eq!(result.outcome, Failed);
    assert_eq!(
        result.detail.unwrap().message,
        format!("{LOGIN_A}: the token endpoint timed out. Try again in a few minutes.")
    );
    let peer = &candidate.ready.identities[&crate::current_uid()];
    let claim = chat_claim();
    let call = candidate.ready.broker.sign_aws_post(
        (&peer.context, peer.attestor.as_ref()),
        &claim,
        TraceParent::new([1; 16], [1; 8], 1).unwrap(),
        (&target, [1; 32]),
        Duration::from_secs(10),
    );
    tokio::pin!(call);
    let (_socket, _) = tokio::select! {
        socket = listener.accept() => socket.unwrap(),
        _ = &mut call => panic!("gateway exchange never started"),
    };
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    assert_eq!(call.await, Err(AwsRefusal::Timeout));
    assert!(service.api.requests.try_recv().is_err());
}

#[tokio::test]
async fn check_pairs_only_aws_signing_with_a_role_and_reports_both_invalid_fields() {
    use crate::secrets::SecretMapError;
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let mut deployment = deployment(&tls, &service, "https://sts.example.com");
    assert_eq!(deployment.checked().await, Checked::default());
    let role = deployment.secrets[0]["source"]["exchange"].take();
    let bearer =
        json!({"tokenEndpoint":"https://sso.example.com","clientId":"probe","scope":"reports"});
    for (exchange, sink) in [(role, "httpBearer"), (bearer, "awsSigV4")] {
        deployment.secrets[0]["source"]["exchange"] = exchange;
        deployment.secrets[0]["bindings"][0]["sink"] = json!(sink);
        deployment.write();
        let report = crate::check(deployment.config(), None, None).await;
        assert!(report.problems.iter().any(|error| matches!(error,
            BrokerdError::Secrets(SecretMapError::Validation { problems }) if problems.len() == 1
        )), "{:?}",report.problems);
    }
    deployment.secrets[0]["source"]["exchange"] =
        json!({"tokenEndpoint":"http://sts.example.com","roleArn":" "});
    deployment.write();
    let report = crate::check(deployment.config(), None, None).await;
    assert!(report.problems.iter().any(|error| matches!(error,
        BrokerdError::Secrets(SecretMapError::SignedJwtValidation { jwt_problems, .. }) if jwt_problems.len() == 2
    )), "{:?}",report.problems);
    deployment.secrets[0]["source"]["exchange"]["clientId"] = json!("unexpected");
    deployment.write();
    let report = crate::check(deployment.config(), None, None).await;
    assert!(
        report
            .problems
            .iter()
            .any(|error| matches!(error, BrokerdError::Secrets(SecretMapError::Decode { .. })))
    );
}

fn gateway_target(deployment: &mut Deployment, service: &Service) -> AwsTarget {
    deployment.policies.push_str(r#"
@id("model") permit(principal == Dekopon::Principal::"alice",
    action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"drn:secret:example/service-a")
when { context.agent == "reader" && context.selection == "model"
    && context has transport && context.transport == "work"
    && context has conversation && context.conversation.kind == "directMessage"
    && context has startedBy && context.startedBy == "person" };
"#);
    let path = "/model/profile%2Fdemo%3A0/converse-stream";
    deployment.secrets[0]["gatewayAws"] =
        json!({"service":"bedrock","region":"us-east-1","paths":[path]});
    AwsTarget {
        login: LOGIN_A.parse().unwrap(),
        service: "bedrock".into(),
        region: "us-east-1".into(),
        host: service.authority.clone(),
        path: path.into(),
    }
}

#[tokio::test]
async fn gateway_post_checks_the_entire_scope_before_sts_and_keeps_failures_distinct() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 0);
    let sts = TokenApi::serving(
        &tls,
        vec![
            response("403 Forbidden", "denied"),
            response("200 OK", "bad xml"),
            response("200 OK", &credentials(SECRET)),
            response("200 OK", &credentials(TOKEN_A).replace(ACCESS, SECRET)),
            response("200 OK", &credentials(TOKEN_A)),
        ],
    );
    let mut deployment = deployment(&tls, &service, &sts.endpoint);
    let target = gateway_target(&mut deployment, &service);
    let path = target.path.as_str();
    deployment.document["agents"]["other"] = json!({"credentials":{}});
    deployment.policies.push_str(r#"@id("allow-prompt") permit(principal,action == Dekopon::Action::"agent.prompt",resource == Dekopon::Agent::"other");"#);
    let broker = deployment.serving().await;
    let active = broker.active();
    let peer = &active.ready.identities[&crate::current_uid()];
    let trace = TraceParent::new([1; 16], [1; 8], 1).unwrap();
    let claim = chat_claim();
    let mut other = claim.clone();
    other.agent = "other".parse().unwrap();
    let mut denied = claim.clone();
    denied.agent = "denied".parse().unwrap();
    let sign = async |claim: &Attestation, target: &AwsTarget| {
        active
            .ready
            .broker
            .sign_aws_post(
                (&peer.context, peer.attestor.as_ref()),
                claim,
                trace,
                (target, [1; 32]),
                Duration::from_secs(10),
            )
            .await
    };
    let channel = tool_lists::claim(
        "drn:slack:user:t0123abc:u0123abc",
        "first",
        dekopon_broker::ConversationKind::Channel,
    );
    let mut elsewhere = claim.clone();
    elsewhere.scope.as_mut().unwrap().transport = "other".parse().unwrap();
    let mut job = claim.clone();
    job.scope.as_mut().unwrap().trigger = dekopon_broker_protocol::Trigger::Job;
    for (caller, request, why) in [
        (&channel, target.clone(), AwsRefusal::Policy),
        (&elsewhere, target.clone(), AwsRefusal::Policy),
        (&job, target.clone(), AwsRefusal::Policy),
        (
            &claim,
            AwsTarget {
                host: "elsewhere.example".into(),
                ..target.clone()
            },
            AwsRefusal::Host,
        ),
        (
            &claim,
            AwsTarget {
                service: "s3".into(),
                ..target.clone()
            },
            AwsRefusal::Service,
        ),
        (
            &claim,
            AwsTarget {
                region: "us-east-2".into(),
                ..target.clone()
            },
            AwsRefusal::Region,
        ),
        (
            &claim,
            AwsTarget {
                path: path.replace("%2F", "/"),
                ..target.clone()
            },
            AwsRefusal::Path,
        ),
        (
            &claim,
            AwsTarget {
                path: path.replace("demo", "other"),
                ..target.clone()
            },
            AwsRefusal::Path,
        ),
        (&other, target.clone(), AwsRefusal::Policy),
        (&denied, target.clone(), AwsRefusal::Caller),
    ] {
        assert_eq!(sign(caller, &request).await, Err(why));
        assert!(sts.requests.try_recv().is_err());
    }
    for reason in [
        AwsRefusal::Refused,
        AwsRefusal::Invalid,
        AwsRefusal::Invalid,
        AwsRefusal::Invalid,
    ] {
        assert_eq!(sign(&claim, &target).await, Err(reason));
    }
    let signed = sign(&claim, &target).await.unwrap();
    let wire = serde_json::to_string(&signed).unwrap();
    assert!(!wire.contains(SECRET));
    let debug = format!("{signed:?}");
    assert!(!debug.contains(TOKEN_A) && !debug.contains(SECRET) && !debug.contains(ACCESS));
    assert_eq!(sts.requests.try_iter().count(), 5);
}

#[tokio::test]
async fn plugin_and_model_permits_for_the_same_login_do_not_cross() {
    let tls = TestTls::new();
    for plugin in [false, true] {
        let service = Service::ok(&tls, usize::from(plugin));
        let sts = TokenApi::serving(&tls, vec![response("200 OK", &credentials(TOKEN_A))]);
        let mut deployment = deployment(&tls, &service, &sts.endpoint);
        let target = gateway_target(&mut deployment, &service);
        deployment.list("http-probe", json!({"pick":[LOGIN_A]}));
        if plugin {
            deployment.policies = deployment
                .policies
                .replace(r#"selection == "model""#, r#"selection == "proposed""#);
        }
        let broker = deployment.serving().await;
        let active = broker.active();
        let peer = &active.ready.identities[&crate::current_uid()];
        let signed = active
            .ready
            .broker
            .sign_aws_post(
                (&peer.context, peer.attestor.as_ref()),
                &chat_claim(),
                TraceParent::new([1; 16], [1; 8], 1).unwrap(),
                (&target, [1; 32]),
                Duration::from_secs(10),
            )
            .await;
        if plugin {
            assert_eq!(signed, Err(AwsRefusal::Policy));
            assert!(sts.requests.try_recv().is_err());
        } else {
            signed.unwrap();
        }
        let result = run_proposal(
            &active,
            FETCH,
            json!({"uri":format!("https://{}/items", service.authority)}),
            Some(proposal("s3", "us-east-1")),
            chat_claim(),
        )
        .await
        .0;
        assert_eq!(
            result.result.outcome,
            if plugin { Succeeded } else { Denied }
        );
        assert_eq!(service.api.requests.try_iter().count(), usize::from(plugin));
        assert_eq!(sts.requests.try_iter().count(), 1);
    }
}
