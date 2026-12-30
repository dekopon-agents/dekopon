use super::*;
use crate::secrets::signed_jwt_tests::{KEY, published, verified_claims};
use dekopon_test_support::LoopbackServer;

const FAMILY: &str = "*.site.example";
const ROLES: &str = "drn:secret:shop/login/*";
const BUYER: &str = "drn:secret:shop/login/shopper/buyer";

fn deployment(tls: &TestTls, keys: &LoopbackServer) -> Deployment {
    let mut deployment = Deployment::new(
        tls,
        &[
            FAMILY,
            "outside.example",
            "a.site.example.evil.test",
            "a.site.example:8443",
            "a.site.example:80",
        ],
    );
    deployment.document["http"]["nonPublicHttps"] =
        json!(["a.site.example:443", "b.site.example:443"]);
    let key = deployment.root.path().join("key.pem");
    write_owner_only(&key, KEY);
    let mut login = binding("shop", "httpBearer", &[FETCH], &[FAMILY]);
    login["allowedMethods"] = json!(["GET"]);
    login["allowedPaths"] = json!([{"match":"exact", "path":"/items"}]);
    deployment.secrets.push(json!({
        "drn":ROLES, "destinations":[FAMILY], "bindings":[login],
        "source":{"kind":"signedJwt","privateKey":key,"iss":"https://issuer.example",
            "jwksUri":keys.url(),"ttl":60,"aud":"https://*.site.example","menu":"/.well-known/logins"}
    }));
    deployment.needs_none(&[FETCH], &[FAMILY]);
    deployment.secrets[1]["bindings"][0]["allowedPaths"] =
        json!([{"match":"exact","path":"/.well-known/logins"}]);
    deployment.list("http-probe", json!({"default":[NO_LOGIN],"pick":[ROLES]}));
    deployment.policies.push_str(
        r#"
@id("shop")
permit(principal, action == Dekopon::Action::"secret.use",
       resource in Dekopon::Secret::"drn:secret:shop/login");
@id("staff")
forbid(principal, action == Dekopon::Action::"secret.use",
       resource in Dekopon::Secret::"drn:secret:shop/login/staff");"#,
    );
    deployment
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_role_signs_only_the_requested_site_and_never_follows_a_redirect() {
    let names = ["a.site.example", "b.site.example"]
        .map(str::to_owned)
        .to_vec();
    let tls = TestTls::for_names(names.clone());
    let ok = response("200 OK", "{}");
    let redirect = b"HTTP/1.1 302 Found\r\nLocation: https://b.site.example/items\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let service = Service::answering(&tls, vec![ok.clone(), redirect.to_vec(), ok.clone(), ok]);
    let mut pin = dekopon_http_host::LoopbackHttpsPin::new(
        &service.authority,
        service
            .api
            .endpoint
            .trim_start_matches("https://")
            .parse()
            .unwrap(),
        tls.ca_pem.clone().into_bytes(),
    )
    .unwrap();
    pin.dns_names = names;
    let (kid, jwks) = published();
    let keys = LoopbackServer::until_stopped(&response("200 OK", &jwks.to_string()));
    let mut deployment = deployment(&tls, &keys);
    assert!(deployment.checked().await.problems.is_empty());
    let broker = crate::CONTROL_RELOAD_HTTPS_PIN
        .scope(pin.clone(), deployment.serving())
        .await;
    let active = broker.active();
    let peer = &active.ready.identities[&crate::current_uid()];
    let page = active
        .ready
        .broker
        .run_command(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&chat_claim()),
            "httpprobe",
            &["--help".into()],
            false,
        )
        .await
        .unwrap();
    let dekopon_broker_host::CommandRunOutcome::Rendered { stdout, .. } = page else {
        panic!("expected help")
    };
    assert!(stdout.lines().any(|line| line == "  drn:secret:shop/login/ROLE  for one site of https://*.site.example  roles: https://SITE/.well-known/logins"),"{stdout}");
    let (menu, _) = run(
        &active,
        FETCH,
        json!({"uri":"https://a.site.example/.well-known/logins"}),
        None,
    )
    .await;
    assert_eq!(menu.result.outcome, Succeeded);
    let heard = || String::from_utf8(service.api.requests.try_recv().unwrap()).unwrap();
    let request = heard();
    assert!(request.starts_with("GET /.well-known/logins HTTP/1.1\r\n"));
    assert!(Heard::parse(&request).authorization.is_none());

    for (method, uri, role) in [
        ("GET", "https://outside.example/items", BUYER),
        ("GET", "http://a.site.example/items", BUYER),
        ("GET", "https://a.site.example:8443/items", BUYER),
        ("GET", "https://a.site.example.evil.test/items", BUYER),
        ("GET", "https://a.site.example/items/more", BUYER),
        ("GET", "https://a.site.example/items?aud=other", BUYER),
        ("DELETE", "https://a.site.example/items", BUYER),
        (
            "GET",
            "https://a.site.example/items",
            "drn:secret:shop/login/staff/admin",
        ),
    ] {
        let (result, _) = run(
            &active,
            FETCH,
            json!({"uri":uri,"method":method}),
            Some(role),
        )
        .await;
        assert_eq!(result.result.outcome, Denied, "{method} {uri} {role}");
    }
    assert!(keys.recorded().is_empty());
    assert!(service.api.requests.try_recv().is_err());
    let (result, printed) = run(
        &active,
        FETCH,
        json!({"uri":"https://a.site.example/items"}),
        Some(BUYER),
    )
    .await;
    assert_eq!(result.result.outcome, Succeeded);
    assert_eq!(
        serde_json::from_str::<Value>(&printed).unwrap()["status"],
        302
    );
    let mut ids = std::collections::BTreeSet::new();
    let mut verify = |host: &str| {
        let origin = format!("https://{host}");
        let request = heard();
        assert!(request.starts_with("GET /items HTTP/1.1\r\n"));
        assert!(request.contains(&format!("\r\nhost: {host}\r\n")));
        let header = Heard::parse(&request).authorization.unwrap();
        let claims = verified_claims(header.strip_prefix("Bearer ").unwrap(), &kid);
        assert_eq!(claims["aud"], origin);
        assert_eq!(claims["role"], "shopper/buyer");
        assert_eq!(claims["sub"], "drn:principal:alice");
        assert_eq!(claims["act"]["sub"], "drn:agent:reader");
        assert!(ids.insert(claims["jti"].as_str().unwrap().to_owned()));
    };
    verify("a.site.example");
    assert!(service.api.requests.try_recv().is_err());

    deployment.two_requests(
        "GET",
        "https://b.site.example/items",
        "https://a.site.example/items",
    );
    deployment.secrets[0]["bindings"][0]["maxInjections"] = json!(2);
    deployment.list("http-probe", json!({"pick":[ROLES]}));
    let broker = crate::CONTROL_RELOAD_HTTPS_PIN
        .scope(pin, deployment.serving())
        .await;
    assert_eq!(
        visit(&broker, FETCH, "a.site.example").await,
        refused("name a login with --secret: drn:secret:shop/login/ROLE")
    );
    let (result, _) = run(&broker.active(), FETCH, json!({}), Some(BUYER)).await;
    assert_eq!(result.result.outcome, Succeeded, "{result:?}");
    verify("b.site.example");
    verify("a.site.example");
    assert!(service.api.requests.try_recv().is_err());
    assert_eq!(keys.stop().len(), 3);
    let (failed, _) = run(
        &active,
        FETCH,
        json!({"uri":"https://a.site.example/items"}),
        Some(BUYER),
    )
    .await;
    assert_eq!(failed.result.outcome, Failed);
    assert_eq!(
        failed.result.detail.unwrap().message,
        dekopon_broker::LoginFailure::Unanswered.to_string()
    );
    assert!(service.api.requests.try_recv().is_err());
}

#[tokio::test]
async fn check_and_boot_name_every_login_that_cannot_cover_its_hosts() {
    let keys = LoopbackServer::until_stopped(&response("200 OK", &published().1.to_string()));
    let mut deployment = deployment(&TestTls::new(), &keys);
    let mut exact = deployment.secrets[0].clone();
    exact["drn"] = json!("drn:secret:shop/single/*");
    exact["bindings"][0]["id"] = json!("single");
    exact["source"]["aud"] = json!("https://a.site.example");
    let sites = json!(["a.site.example", "b.site.example"]);
    exact["destinations"] = sites.clone();
    exact["bindings"][0]["allowedHosts"] = sites;
    deployment.secrets.push(exact);

    let hosts = json!([
        "*.example",
        "site.example",
        "a.site.example.evil.test",
        "a.site.example:8443",
        "*.inner.site.example",
        "A.SITE.EXAMPLE:443"
    ]);
    deployment.secrets[0]["destinations"] = hosts.clone();
    deployment.secrets[0]["bindings"][0]["allowedHosts"] = hosts;
    let root = deployment.root.path();
    let control = json!({"kind":"signedJwt","iss":"https://issuer.example","privateKey":root.join("key.pem"),"jwksUri":keys.url()});
    let mut exchange = control.clone();
    exchange["exchange"] =
        json!({"tokenEndpoint":"https://issuer.example/token","clientId":"probe","scope":"openid"});
    for (name, source) in [
        (
            "stored",
            json!({"kind":"secureFile","path":root.join("service-a")}),
        ),
        (
            "oauth",
            json!({"kind":"oauth2Refresh","recordPath":root.join("record"),"tokenEndpoint":"https://issuer.example/token","clientId":"probe"}),
        ),
        ("control", control),
        ("exchange", exchange),
    ] {
        let mut login = binding(name, "httpBearer", &[FETCH], &[FAMILY]);
        if source["kind"] == "signedJwt" {
            login["operation"] = json!("api.access");
        }
        deployment.secrets.push(
            json!({"drn":format!("drn:secret:shop/{name}"),"source":source,
            "destinations":[FAMILY],"bindings":[login]}),
        );
    }
    deployment.write();
    let path = deployment.config();
    for report in [
        crate::check(&path, None, None).await,
        candidate_or_refusal(&path, Mode::Boot).await.1,
    ] {
        let [BrokerdError::Secrets(crate::SecretMapError::Validation { problems })] =
            report.problems.as_slice()
        else {
            panic!("expected secret map conflicts: {report:?}");
        };
        assert_eq!(problems.len(), 13, "{problems:?}");
        assert!(problems.iter().any(|problem| problem ==
            r#"drn:secret:shop/single/* binding #1: narrow allowedHosts to the signedJwt aud, which excludes "b.site.example""#
        ), "{problems:?}");
        for host in [
            "*.example",
            "site.example",
            "a.site.example.evil.test",
            "a.site.example:8443",
        ] {
            assert!(problems.contains(&format!("{ROLES} binding #1: narrow allowedHosts to the signedJwt aud, which excludes {host:?}")),"{problems:?}");
        }
        for name in ["stored", "oauth", "control", "exchange"] {
            for reason in [
                "invalid destination",
                "binding #1 is invalid: invalid allowedHosts",
            ] {
                assert!(
                    problems.iter().any(|problem| problem
                        .starts_with(&format!("drn:secret:shop/{name} {reason}"))
                        && problem.contains(FAMILY)),
                    "{problems:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn an_egress_push_requires_exact_hosts_for_named_and_host_selected_bearers() {
    let keys = LoopbackServer::until_stopped(&response("200 OK", &published().1.to_string()));
    let mut deployment = deployment(&TestTls::new(), &keys);
    let mut fixed = deployment.secrets[0].clone();
    fixed["drn"] = json!(LOGIN_A);
    fixed["bindings"][0]["id"] = json!("fixed");
    fixed["source"].as_object_mut().unwrap().remove("menu");
    fixed["source"]["claims"] = json!({
        "sub": "buyer", "org": "shop", "role": "buyer", "email": "buyer@example.test"
    });
    deployment.secrets.push(fixed);
    deployment.list(
        "http-probe",
        json!({"default":[LOGIN_A, NO_LOGIN],"pick":[ROLES]}),
    );
    deployment.secrets[1]["destinations"] = json!(["outside.example"]);
    deployment.secrets[1]["bindings"][0]["allowedHosts"] = json!(["outside.example"]);
    let broker = deployment.serving().await;
    deployment.enable_egress();
    deployment.write();
    let path = deployment.config();
    for report in [
        crate::check(&path, None, None).await,
        candidate_or_refusal(&path, Mode::Boot).await.1,
    ] {
        let [BrokerdError::Credentials { problems }] = report.problems.as_slice() else {
            panic!("expected credential conflicts: {report:?}");
        };
        assert_eq!(problems.len(), 2);
        for secret in [ROLES, LOGIN_A] {
            let expected = dekopon_broker::CredentialProblem::WildcardEgressBearer {
                provider: "http-probe".parse().unwrap(),
                capability: FETCH.parse().unwrap(),
                secret: dekopon_core::SecretDrn::parse_entry(secret.into()).unwrap(),
            };
            assert!(
                problems
                    .iter()
                    .any(|problem| problem.file == path && problem.problem == expected)
            );
        }
    }
    assert_eq!(reloaded(&broker).await.1, Reload::Refused);
}
