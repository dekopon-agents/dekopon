use std::time::Duration;

use super::*;

fn deployment(tls: &TestTls, service: &Service, endpoint: &str) -> (Deployment, Verifier) {
    let mut deployment = Deployment::new(tls, &[&service.authority]);
    deployment.login(LOGIN_A, "service-a", &[FETCH, PURGE], &service.authority);
    deployment.list("http-probe", json!([LOGIN_A]));
    let verifier = deployment.sign_first_login(endpoint);
    deployment.secrets[0]["source"]["exchange"] = json!({
        "tokenEndpoint": format!("{endpoint}/token"),
        "clientId":"example-cli", "scope":"openid groups",
        "parameters":{"connector_id":"dekopon", "resource":"urn:test:a+b&c"}
    });
    (deployment, verifier)
}

fn granted(value: &str) -> Vec<u8> {
    response(
        "200 OK",
        &json!({"access_token":value,"expires_in":120}).to_string(),
    )
}

#[tokio::test]
async fn the_exchange_is_bound_to_the_caller_and_only_the_service_token_reaches_the_api() {
    use tracing::instrument::WithSubscriber as _;
    let tls = TestTls::new();
    let service = Service::answering(
        &tls,
        vec![
            response("200 OK", "{}"),
            response("401 Unauthorized", "{}"),
            response("200 OK", "{}"),
            response("200 OK", TOKEN_A),
        ],
    );
    let endpoint = TokenApi::serving(
        &tls,
        vec![granted(TOKEN_A), granted(TOKEN_B), granted(TOKEN_A)],
    );
    let (deployment, verifier) = deployment(&tls, &service, &endpoint.endpoint);
    let broker = deployment.serving().await;
    let capture = CaptureLayer::workspace();
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(capture.clone()));
    let call = async |login: Option<&str>, path: &str| {
        run(
            &broker.active(),
            FETCH,
            json!({"uri":format!("https://{}{path}",service.authority)}),
            login,
        )
        .with_subscriber(subscriber.clone())
        .await
    };
    assert_eq!(call(None, "/items?bad=1").await.0.result.outcome, Denied);
    assert!(endpoint.requests.try_recv().is_err());
    let mut subjects = Vec::new();
    for (index, (login, expected)) in [
        (None, TOKEN_A),
        (Some(LOGIN_A), TOKEN_A),
        (None, TOKEN_B),
        (Some(LOGIN_A), TOKEN_A),
    ]
    .into_iter()
    .enumerate()
    {
        if index == 3 {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(121)).await;
            tokio::time::resume();
        }
        let (result, printed) = call(login, "/items").await;
        assert_eq!(
            result.result.outcome,
            if index == 3 { Denied } else { Succeeded },
            "{index} {:?}",
            result.result.error
        );
        assert!(!printed.contains(expected));
        if index != 1 {
            let post = String::from_utf8(endpoint.requests.try_recv().unwrap()).unwrap();
            assert!(post.starts_with("POST /token HTTP/1.1\r\n"));
            let (headers, body) = post.split_once("\r\n\r\n").unwrap();
            assert!(headers.contains("content-type: application/x-www-form-urlencoded"));
            assert!(Heard::parse(headers).authorization.is_none());
            let (fields, subject) = body.split_once("&subject_token=").unwrap();
            assert_eq!(
                fields,
                "client_id=example-cli&connector_id=dekopon&grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange&resource=urn%3Atest%3Aa%2Bb%26c&scope=openid+groups&subject_token_type=urn%3Aietf%3Aparams%3Aoauth%3Atoken-type%3Aid_token"
            );
            let proof = verifier
                .verify_http(subject, "api.access", RequestBody::Empty)
                .await
                .unwrap();
            assert_eq!(proof.scope.principal.as_str(), "alice");
            assert_eq!(proof.scope.agent.as_str(), "reader");
            subjects.push(subject.to_owned());
        }
        assert!(endpoint.requests.try_recv().is_err());
        let get = String::from_utf8(service.api.requests.try_recv().unwrap()).unwrap();
        assert!(get.starts_with("GET /items HTTP/1.1\r\n"));
        assert_eq!(Heard::new(get.into_bytes()).authorization, bearer(expected));
        assert!(service.api.requests.try_recv().is_err());
    }
    let trace = capture.text();
    assert!(trace.contains("broker.credential.exchange"));
    assert!(!trace.contains(TOKEN_A) && !trace.contains(TOKEN_B));
    assert!(subjects.iter().all(|subject| !trace.contains(subject)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_unauthorized_response_leaves_the_replacement_cached() {
    let tls = TestTls::new();
    let (started, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    let slow = TokenApi::serving_with(
        &tls,
        vec![move || {
            started.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(10)).unwrap();
            response("401 Unauthorized", "{}")
        }],
    );
    let slow_host = slow.endpoint.replace("https://127.0.0.1", "localhost");
    let service = Service::answering(
        &tls,
        vec![
            response("401 Unauthorized", "{}"),
            response("200 OK", "{}"),
            response("200 OK", "{}"),
        ],
    );
    let endpoint = TokenApi::serving(&tls, vec![granted(TOKEN_A), granted(TOKEN_B)]);
    let (mut deployment, _) = deployment(&tls, &service, &endpoint.endpoint);
    let both = json!([service.authority, slow_host]);
    deployment.document["capabilities"]["http-probe"]["constraints"]["http"]["allowedHosts"] =
        both.clone();
    deployment.document["http"]["nonPublicHttps"] = both.clone();
    deployment.secrets[0]["destinations"] = both.clone();
    deployment.secrets[0]["bindings"][0]["allowedHosts"] = both;
    let broker = deployment.serving().await;
    let late = visit(&broker, FETCH, &slow_host);
    tokio::pin!(late);
    tokio::select! {
        begun = waiting => begun.unwrap(),
        result = &mut late => panic!("service never called: {result:?}"),
    }
    for _ in 0..2 {
        assert_eq!(
            visit(&broker, FETCH, &service.authority).await,
            (Succeeded, None)
        );
    }
    release.send(()).unwrap();
    assert_eq!(late.await, (Succeeded, None));
    assert_eq!(
        visit(&broker, FETCH, &service.authority).await,
        (Succeeded, None)
    );
    assert_eq!(
        Heard::new(slow.requests.try_recv().unwrap()).authorization,
        bearer(TOKEN_A)
    );
    assert_eq!(
        service.authorizations(),
        [bearer(TOKEN_A), bearer(TOKEN_B), bearer(TOKEN_B)]
    );
    assert_eq!(endpoint.requests.try_iter().count(), 2);
}

#[tokio::test]
async fn tokens_without_a_lifetime_and_tokens_from_a_previous_boot_are_not_reused() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 3);
    let endpoint = TokenApi::serving(
        &tls,
        vec![
            response("200 OK", &json!({"access_token":TOKEN_A}).to_string()),
            granted(TOKEN_B),
            granted(TOKEN_A),
        ],
    );
    let (deployment, _) = deployment(&tls, &service, &endpoint.endpoint);
    for calls in [2, 1] {
        let broker = deployment.serving().await;
        for _ in 0..calls {
            assert_eq!(
                visit(&broker, FETCH, &service.authority).await,
                (Succeeded, None)
            );
        }
    }
    assert_eq!(
        service.authorizations(),
        [bearer(TOKEN_A), bearer(TOKEN_B), bearer(TOKEN_A)]
    );
    assert_eq!(endpoint.requests.try_iter().count(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn separate_people_agents_logins_and_bindings_never_reuse_an_exchange() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 6);
    let endpoint = TokenApi::serving(
        &tls,
        (0..5)
            .map(|i| granted(&format!("fixture-exchange-{i}")))
            .collect(),
    );
    let (mut deployment, _) = deployment(&tls, &service, &endpoint.endpoint);
    deployment.list("http-probe", json!({"default":[LOGIN_A],"pick":[LOGIN_B]}));
    let bob = "drn:slack:user:t0123abc:u0123def";
    deployment.document["principals"]["bob"] = json!({"subjects":[bob]});
    deployment.document["agents"]["other"] = deployment.document["agents"]["reader"].clone();
    deployment.policies = r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("pick") permit(principal, action == Dekopon::Action::"secret.use", resource);
        @id("commands") permit(principal, action in [Dekopon::Action::"http-probe.fetch", Dekopon::Action::"http-probe.purge"], resource);"#.into();
    let first = &mut deployment.secrets[0]["bindings"][0];
    first["capabilities"] = json!([FETCH]);
    let mut other = first.clone();
    other["id"] = json!("second");
    other["capabilities"] = json!([PURGE]);
    deployment.secrets[0]["bindings"]
        .as_array_mut()
        .unwrap()
        .push(other);
    let mut second = deployment.secrets[0].clone();
    second["drn"] = json!(LOGIN_B);
    second["bindings"].as_array_mut().unwrap().truncate(1);
    second["bindings"][0]["id"] = json!("service-b");
    deployment.secrets.push(second);
    let broker = deployment.serving().await;
    let other_agent = Attestation {
        agent: "other".parse().unwrap(),
        ..chat_claim()
    };
    for (capability, claim, login, expected) in [
        (FETCH, chat_claim(), None, 0),
        (
            FETCH,
            tool_lists::claim(
                bob,
                "first",
                dekopon_broker::ConversationKind::DirectMessage,
            ),
            None,
            1,
        ),
        (FETCH, other_agent, None, 2),
        (PURGE, chat_claim(), None, 3),
        (FETCH, chat_claim(), Some(LOGIN_B), 4),
        (FETCH, chat_claim(), None, 0),
    ] {
        let uri = format!("https://{}/items", service.authority);
        let (result, _) = run_as(
            &broker.active(),
            capability,
            json!({"uri":uri}),
            login,
            claim,
        )
        .await;
        assert_eq!(
            result.result.outcome, Succeeded,
            "{:?}",
            result.result.error
        );
        assert_eq!(
            service.authorizations(),
            [bearer(&format!("fixture-exchange-{expected}"))]
        );
    }
    assert_eq!(endpoint.requests.try_iter().count(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_exchange_names_the_login_without_sending_the_request() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let endpoint = TokenApi::serving(&tls, vec![
        response("400 Bad Request", r#"{"error":"invalid_grant","error_description":"private details"}"#),
        response("400 Bad Request", &json!({"error":TOKEN_A,"access_token":TOKEN_A}).to_string()),
        response("200 OK", r#"{"access_token":"invalid"}"#),
        response("200 OK", "private details"),
        response("200 OK", "{}"),
        format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {}/redirect\r\nContent-Length: 0\r\n\r\n",service.api.endpoint).into_bytes(),
    ]);
    let (deployment, _) = deployment(&tls, &service, &endpoint.endpoint);
    let broker = deployment.serving().await;
    for cause in [
        "refused the exchange (invalid_grant)",
        "returned HTTP 400 Bad Request",
        "returned an unusable access token",
        "returned an invalid response",
        "returned no access token",
        "returned HTTP 307 Temporary Redirect",
    ] {
        let (result, printed) = run(
            &broker.active(),
            FETCH,
            json!({"uri":format!("https://{}/items", service.authority),"catchError":true}),
            Some(LOGIN_A),
        )
        .await;
        assert_eq!(result.result.outcome, Failed);
        assert_eq!(result.result.error.as_deref(), Some("secret-resolution"));
        assert_eq!(
            result.result.detail.unwrap().message,
            format!("{LOGIN_A}: the token endpoint {cause}. Ask the operator to check this login.")
        );
        assert!(!printed.contains("private details"));
        assert_eq!(endpoint.requests.try_iter().count(), 1);
        assert!(service.api.requests.try_recv().is_err());
    }
}

#[tokio::test]
async fn a_stalled_exchange_times_out_before_the_command_and_never_reaches_the_service() {
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (deployment, _) = deployment(
        &tls,
        &service,
        &format!("https://{}", listener.local_addr().unwrap()),
    );
    let broker = deployment.serving().await;
    let call = visit(&broker, FETCH, &service.authority);
    tokio::pin!(call);
    let (_socket, _) = tokio::select! {
        socket = listener.accept() => socket.unwrap(),
        result = &mut call => panic!("exchange never started: {result:?}"),
    };
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    assert_eq!(
        call.await,
        (
            Failed,
            Some(format!(
                "{LOGIN_A}: the token endpoint timed out. Try again in a few minutes."
            ))
        )
    );
    assert!(service.api.requests.try_recv().is_err());
}

#[tokio::test]
async fn check_rejects_inexact_endpoints_reserved_fields_and_unknown_exchange_keys() {
    use crate::secrets::SecretMapError;
    let tls = TestTls::new();
    let service = Service::ok(&tls, 1);
    let (mut deployment, _) = deployment(&tls, &service, "https://sso.example.com");
    for endpoint in [
        "http://127.0.0.1/token",
        "https://*.example.com/token",
        "https://%2a.example.com/token",
        "https://sso.example.com:0/token",
        "https://user@sso.example.com/token",
        "https://sso.example.com/token?q",
        "https://sso.example.com/token#fragment",
    ] {
        let exchange = &mut deployment.secrets[0]["source"]["exchange"];
        exchange["tokenEndpoint"] = json!(endpoint);
        exchange["parameters"] = json!({
            "subject_token":"replace", "subject_token_type":"replace", "grant_type":"replace",
            "client_id":"replace", "scope":"replace", "client_secret":"forbidden",
        });
        deployment.write();
        let report = crate::check(deployment.config(), None, None).await;
        assert!(
            report.problems.iter().any(|error| matches!(
                error,
                BrokerdError::Secrets(SecretMapError::SignedJwtValidation { jwt_problems, .. })
                    if jwt_problems.len() == 7
            )),
            "{endpoint} {:?}",
            report.problems
        );
    }
    deployment.secrets[0]["source"]["exchange"] = json!({
        "tokenEndpoint":"https://sso.example.com/token", "clientId":"example-cli",
        "scope":"openid", "clientSecret":"forbidden"
    });
    deployment.write();
    let report = crate::check(deployment.config(), None, None).await;
    assert!(
        report
            .problems
            .iter()
            .any(|e| matches!(e, BrokerdError::Secrets(SecretMapError::Decode { .. })))
    );
}
