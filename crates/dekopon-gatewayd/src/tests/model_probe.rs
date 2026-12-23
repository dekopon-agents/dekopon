use super::*;

fn openrouter_model(name: &str, model: &str, timeout_ms: u64) -> Value {
    json!({
        "kind": "openrouter",
        "name": name,
        "model": model,
        "apiKeyEnv": PROBE_KEY_VARIABLE,
        "modalities": ["image"],
        "timeoutMs": timeout_ms,
        "routing": { "requireParameters": true }
    })
}

fn models_fragment(models: Value) -> Value {
    json!({ "apiVersion": config::CONFIG_API_VERSION, "models": models })
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "a vendor that cannot finish writing leaves the probe without an answer, which the \
              calling test asserts on"
)]
fn spawn_fake_vendor() -> FakeVendor {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("fake vendor binds");
    let address = listener.local_addr().expect("fake vendor address");
    listener
        .set_nonblocking(true)
        .expect("fake vendor is pollable");
    let listener = tokio::net::TcpListener::from_std(listener).expect("fake vendor adopts");
    let asked = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&asked);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded_requests = Arc::clone(&requests);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let recorded = Arc::clone(&recorded);
            let recorded_requests = Arc::clone(&recorded_requests);
            tokio::spawn(async move {
                let Some((uri, headers, body)) = read_http_request_parts(&mut stream).await else {
                    return;
                };
                assert_eq!(uri, "/api/v1/chat/completions");
                let model =
                    serde_json::from_str::<Value>(&body).expect("probe body is JSON")["model"]
                        .as_str()
                        .expect("probe names its model")
                        .to_owned();
                let request: Value = serde_json::from_str(&body).unwrap();
                assert_canary_request(&request, usize::from(model != "vendor/text-only"));
                let has_image = request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| {
                        message["content"].as_array().is_some_and(|parts| {
                            parts.iter().any(|part| part["type"] == "image_url")
                        })
                    });
                recorded_requests.lock().push(request);
                recorded.lock().push(model.clone());
                if model == "vendor/deadline" {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                let (status, content_type, response) = if model == "vendor/refused"
                    || model == "vendor/outage"
                    || model == "vendor/image-refused"
                    || (model == "vendor/text-only" && has_image)
                {
                    let authorization = headers
                        .lines()
                        .find(|line| line.to_ascii_lowercase().starts_with("authorization"))
                        .unwrap_or_default()
                        .to_owned();
                    (
                        if model == "vendor/outage" { "503 Service Unavailable" } else { "400 Bad Request" },
                        "application/json",
                        json!({ "error": { "message": format!("no endpoints for this model; you sent {authorization}") } })
                            .to_string(),
                    )
                } else {
                    (
                        "200 OK",
                        "text/event-stream",
                        format!(
                            "data: {}\n\ndata: [DONE]\n\n",
                            json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id": if model == "vendor/incomplete" { "" } else { "call_canary" },"type":"function","function":{"name":"canary","arguments": if model == "vendor/malformed" { "{broken" } else if model == "vendor/wrong-arguments" { "{\"unexpected\":true}" } else { "{}" }}}]},"finish_reason":"tool_calls"}]})
                        ),
                    )
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    response.len()
                );
                use tokio::io::AsyncWriteExt as _;
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.flush().await;
            });
        }
    });
    FakeVendor {
        endpoint: format!("http://{address}/api/v1/chat/completions"),
        asked,
        requests,
    }
}

fn assert_canary_request(request: &Value, expected_images: usize) {
    assert_eq!(request["tools"].as_array().unwrap().len(), 1);
    assert_eq!(request["tools"][0]["function"]["name"], "canary");
    let images = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| part["type"] == "image_url")
        .collect::<Vec<_>>();
    assert_eq!(images.len(), expected_images);
    for image in images {
        assert!(
            image["image_url"]["url"]
                .as_str()
                .unwrap()
                .starts_with("data:image/png;base64,")
        );
    }
    assert!(
        request["max_tokens"]
            .as_u64()
            .is_some_and(|tokens| tokens > 0)
    );
}

#[tokio::test]
async fn check_reports_a_collision_an_unknown_agent_and_a_refused_model_together() {
    let vendor = spawn_fake_vendor();
    let root = temporary();
    let directory = check_fixture(
        root.path(),
        "nobody",
        &[
            (
                "twice.yaml",
                json!({"apiVersion": config::CONFIG_API_VERSION, "catalogPath": "/elsewhere.yaml"}),
            ),
            (
                "vendor.yaml",
                models_fragment(json!([openrouter_model("router", "vendor/refused", 5_000)])),
            ),
        ],
    );

    let report = probed(&directory, &crate::ProbeScope::Every, &vendor).await;

    assert_eq!(report.problems.len(), 3, "{:?}", report.problems);
    assert!(matches!(
        &report.problems[0],
        crate::GatewaydError::Config(ConfigError::Fragments(
            dekopon_core::fragments::FragmentError::Conflicts { .. }
        ))
    ));
    assert!(matches!(
        &report.problems[1],
        crate::GatewaydError::Route(RouteError { problems })
            if matches!(problems.as_slice(), [RouteProblem::UnknownAgent { .. }])
    ));
    let crate::GatewaydError::Probe(problem) = &report.problems[2] else {
        panic!("the third problem is the probe: {:?}", report.problems[2]);
    };
    assert_eq!(problem.model, "router");
    assert_eq!(problem.vendor_model, "vendor/refused");
    assert_eq!(problem.file, directory.join("vendor.yaml"));
    let crate::ProbeError::Vendor(InferenceError::Provider(failure)) = &problem.source else {
        panic!("the vendor's refusal: {:?}", problem.source);
    };
    assert_eq!(failure.status, Some(400));
    assert!(
        failure
            .diagnostic
            .contains("no endpoints for this model; you sent authorization: Bearer [REDACTED]"),
        "{}",
        failure.diagnostic
    );
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        crate::CheckWarning::NotProbed { model, reason: crate::NotProbed::OpenaiCompatible }
            if model == "local-qwen"
    )));
    for line in report
        .problems
        .iter()
        .map(|problem| dekopon_core::error_chain(problem))
        .chain(
            report
                .warnings
                .iter()
                .map(|warning| dekopon_core::error_chain(warning)),
        )
    {
        assert!(!line.contains(PROBE_KEY), "{line}");
    }
}

#[tokio::test]
async fn changed_model_is_compared_with_active_memory_not_the_overwritten_source() {
    let vendor = spawn_fake_vendor();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: probe_environment,
    };
    let root = catalog_root();
    let mut document = document(root.path());
    document["models"]
        .as_array_mut()
        .unwrap()
        .push(openrouter_model("router", "vendor/kept", 5_000));
    let path = write_config(root.path(), &document);
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let active_routes = active_routes(&active);
    let sources = gateway_sources(&active).await;
    document["models"][1]["model"] = json!("vendor/refused");
    write_config(root.path(), &document);
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        Some((&crate::ProbeScope::Every, &environment)),
        Some((&active, &sources, &active_routes)),
    )
    .await;
    assert!(candidate.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        crate::GatewaydError::Probe(problem) if problem.model == "router"
    )));
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/refused"]);
}

#[tokio::test]
async fn model_ca_only_changes_reprobe_otherwise_unchanged_models() {
    let vendor = spawn_fake_vendor();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: probe_environment,
    };
    let root = catalog_root();
    let ca = root.path().join("roots.pem");
    let generate_ca = || {
        rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .unwrap()
            .cert
            .pem()
    };
    fs::write(&ca, generate_ca()).unwrap();
    let mut document = document(root.path());
    document["extraCABundles"] = json!([ca]);
    document["models"]
        .as_array_mut()
        .unwrap()
        .push(openrouter_model("router", "vendor/accepted", 5_000));
    let path = write_config(root.path(), &document);
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let active_routes = active_routes(&active);
    let sources = gateway_sources(&active).await;
    for changed in [false, true] {
        if changed {
            fs::write(&ca, generate_ca()).unwrap();
        }
        let (candidate, report) = crate::load_candidate_against(
            &path,
            None,
            config::LoadMode::Boot,
            Some((&crate::ProbeScope::Every, &environment)),
            Some((&active, &sources, &active_routes)),
        )
        .await;
        assert!(candidate.is_some(), "{report:?}");
        assert!(report.problems.is_empty());
        assert_eq!(vendor.asked.lock().len(), usize::from(changed));
    }
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/accepted"]);
}

#[tokio::test]
async fn changed_model_probe_refusal_or_outage_never_prepares_a_candidate_and_repair_does() {
    let vendor = spawn_fake_vendor();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: probe_environment,
    };
    let root = catalog_root();
    let live_path = write_config(root.path(), &document(root.path()));
    let active = config::load(&live_path, crate::current_uid())
        .await
        .unwrap();
    let active_routes = active_routes(&active);
    let sources = gateway_sources(&active).await;
    let mut candidate = document(root.path());
    for (model, status) in [("vendor/refused", 400), ("vendor/outage", 503)] {
        candidate["models"]
            .as_array_mut()
            .unwrap()
            .push(openrouter_model("router", model, 5_000));
        let path = write_config(root.path(), &candidate);
        let (prepared, report) = crate::load_candidate_against(
            &path,
            None,
            config::LoadMode::Boot,
            Some((&crate::ProbeScope::Every, &environment)),
            Some((&active, &sources, &active_routes)),
        )
        .await;
        assert!(prepared.is_none());
        assert!(report.problems.iter().any(|problem| matches!(problem,
            crate::GatewaydError::Probe(problem)
                if matches!(&problem.source, crate::ProbeError::Vendor(InferenceError::Provider(failure))
                    if failure.status == Some(status))
        )), "{report:?}");
        candidate["models"].as_array_mut().unwrap().pop();
    }
    candidate["models"]
        .as_array_mut()
        .unwrap()
        .push(openrouter_model("router", "vendor/accepted", 5_000));
    candidate["models"].as_array_mut().unwrap().push(json!({
        "kind": "chatgptSubscription", "name": "subscription", "model": "gpt-test", "timeoutMs": 5_000
    }));
    let path = write_config(root.path(), &candidate);
    let (prepared, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        Some((&crate::ProbeScope::Every, &environment)),
        Some((&active, &sources, &active_routes)),
    )
    .await;
    let prepared = prepared.expect("repair prepares a full candidate");
    assert!(prepared.sources.config.0.contains_key(&path));
    assert!(
        prepared
            .sources
            .catalog
            .0
            .contains_key(&root.path().join("dekopon.yaml"))
    );
    assert!(
        prepared
            .sources
            .still_current(&path, &prepared.config.catalog_path, crate::current_uid())
            .await
            .unwrap()
    );
    fs::write(root.path().join("dekopon.yaml"), "changed while preparing").unwrap();
    assert!(
        !prepared
            .sources
            .still_current(&path, &prepared.config.catalog_path, crate::current_uid())
            .await
            .unwrap()
    );
    fs::write(
        root.path().join("dekopon.yaml"),
        catalog_text(true, Some("reasoning")),
    )
    .unwrap();
    assert!(
        prepared
            .sources
            .still_current(&path, &prepared.config.catalog_path, crate::current_uid())
            .await
            .unwrap()
    );
    assert!(report.warnings.iter().any(|warning| matches!(warning,
        crate::CheckWarning::NotProbed { model, reason: crate::NotProbed::SubscriptionAuth }
            if model == "subscription"
    )));
    assert_eq!(
        vendor.asked.lock().as_slice(),
        ["vendor/refused", "vendor/outage", "vendor/accepted"]
    );
}

#[tokio::test]
async fn only_a_model_absent_from_or_different_in_the_live_config_is_probed() {
    let vendor = spawn_fake_vendor();
    let live_root = temporary();
    let live = check_fixture(
        live_root.path(),
        "reviewer",
        &[(
            "vendor.yaml",
            models_fragment(json!([
                openrouter_model("kept", "vendor/kept", 5_000),
                openrouter_model("retuned", "vendor/retuned", 5_000),
                { "kind": "chatgptSubscription", "name": "astra", "model": "gpt-astra", "timeoutMs": 5_000 },
            ])),
        )],
    );
    let candidate_root = temporary();
    let candidate = check_fixture(
        candidate_root.path(),
        "reviewer",
        &[(
            "vendor.yaml",
            models_fragment(json!([
                openrouter_model("kept", "vendor/kept", 5_000),
                openrouter_model("retuned", "vendor/retuned", 6_000),
                openrouter_model("added", "vendor/added", 5_000),
                { "kind": "chatgptSubscription", "name": "astra", "model": "gpt-astra", "timeoutMs": 5_000 },
                { "kind": "chatgptSubscription", "name": "terra", "model": "gpt-terra", "timeoutMs": 5_000 },
            ])),
        )],
    );

    let report = probed(&candidate, &crate::ProbeScope::ChangedFrom(live), &vendor).await;

    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let mut asked = vendor.asked.lock().clone();
    asked.sort();
    assert_eq!(asked, ["vendor/added", "vendor/retuned"]);
    let not_probed = report
        .warnings
        .iter()
        .filter_map(|warning| {
            if let crate::CheckWarning::NotProbed { model, reason } = warning {
                Some((model.as_str(), *reason))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert!(
        matches!(
            not_probed.as_slice(),
            [("terra", crate::NotProbed::SubscriptionAuth)]
        ),
        "{not_probed:?}"
    );
}

#[tokio::test]
async fn an_image_refusal_names_the_model_routes_and_vendor_status() {
    canary_result("vendor/image-refused", false).await;
}

#[tokio::test]
async fn a_malformed_canary_tool_call_refuses_the_model() {
    canary_result("vendor/malformed", false).await;
}

#[tokio::test]
async fn a_well_formed_canary_tool_call_passes() {
    canary_result("vendor/accepted", true).await;
}

async fn canary_result(model: &str, passes: bool) {
    let vendor = spawn_fake_vendor();
    let root = catalog_root();
    let mut document = document(root.path());
    document["models"] = json!([openrouter_model("router", model, 5_000)]);
    document["models"][0]["effort"] = json!("xhigh");
    document["routes"][0]["model"] = json!("router");
    let path = write_config(root.path(), &document);
    let report = probed(&path, &crate::ProbeScope::Every, &vendor).await;
    if passes {
        assert!(report.problems.is_empty(), "{report:?}");
    } else {
        let [crate::GatewaydError::Probe(problem)] = report.problems.as_slice() else {
            panic!("{report:?}")
        };
        assert_eq!(problem.model, "router");
        assert_eq!(problem.routes, ["dev:reviewer"]);
        let diagnostic = crate::gateway::reload_problem(&report.problems[0]);
        assert!(diagnostic.contains("router"), "{diagnostic}");
        assert!(diagnostic.contains("dev:reviewer"), "{diagnostic}");
        assert!(diagnostic.contains("effort xhigh"), "{diagnostic}");
        assert!(
            diagnostic.contains(if model == "vendor/image-refused" {
                "400"
            } else {
                "200"
            }),
            "{diagnostic}"
        );
        assert!(!diagnostic.contains(PROBE_KEY), "{diagnostic}");
        match model {
            "vendor/image-refused" => assert!(matches!(&problem.source,
                crate::ProbeError::Vendor(InferenceError::Provider(failure)) if failure.status == Some(400))),
            "vendor/malformed" | "vendor/incomplete" => assert!(matches!(
                &problem.source,
                crate::ProbeError::MalformedResponse(_)
            )),
            "vendor/wrong-arguments" => assert!(matches!(
                &problem.source,
                crate::ProbeError::InvalidToolCall
            )),

            _ => panic!("unexpected test model"),
        }
    }
    assert_eq!(vendor.asked.lock().as_slice(), [model]);
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 1);
    assert_eq!(
        vendor.requests.lock()[0]["reasoning"],
        json!({"effort":"xhigh"})
    );
    assert_eq!(vendor.requests.lock()[0]["max_tokens"], 1024);
}

#[tokio::test]
async fn probe_budget_change_reprobes_on_check_and_reload_without_changing_serving_budget() {
    let vendor = spawn_fake_vendor();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: |variable| (variable == "PATH").then(|| PROBE_KEY.into()),
    };
    let root = catalog_root();
    let mut document = document(root.path());
    let mut model = openrouter_model("router", "vendor/accepted", 5_000);
    model["generation"] = json!({"maxOutputTokens": 4096});
    model["apiKeyEnv"] = json!("PATH");
    document["models"] = json!([model]);
    document["routes"][0]["model"] = json!("router");
    let path = write_config(root.path(), &document);
    let baseline = root.path().join("baseline.json");
    fs::copy(&path, &baseline).unwrap();
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let routes = active_routes(&active);
    let sources = gateway_sources(&active).await;

    document["probe"] = json!({"maxOutputTokens": 2048});
    write_config(root.path(), &document);
    let (_, report) = crate::load_candidate(
        &path,
        None,
        config::LoadMode::Check,
        Some((&crate::ProbeScope::ChangedFrom(baseline), &environment)),
    )
    .await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(vendor.requests.lock()[0]["max_tokens"], 2048);

    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        Some((&crate::ProbeScope::Every, &environment)),
        Some((&active, &sources, &routes)),
    )
    .await;
    assert!(report.problems.is_empty(), "{report:?}");
    let candidate = candidate.expect("reload prepares the changed budget");
    assert_eq!(candidate.config.probe.max_output_tokens.get(), 2048);
    assert_eq!(active.probe.max_output_tokens.get(), 1024);
    assert_eq!(
        vendor.asked.lock().as_slice(),
        ["vendor/accepted", "vendor/accepted"]
    );
    assert_eq!(vendor.requests.lock()[1]["max_tokens"], 2048);
    let crate::config::ModelConfig::Openrouter { generation, .. } = &candidate.config.models[0]
    else {
        panic!("expected OpenRouter model")
    };
    assert_eq!(
        generation
            .as_ref()
            .unwrap()
            .max_output_tokens
            .unwrap()
            .get(),
        4096
    );
}

#[tokio::test]
async fn a_failed_probe_budget_change_does_not_prepare_a_reload() {
    let vendor = spawn_fake_vendor();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: |variable| (variable == "PATH").then(|| PROBE_KEY.into()),
    };
    let root = catalog_root();
    let mut document = document(root.path());
    let mut model = openrouter_model("router", "vendor/refused", 5_000);
    model["apiKeyEnv"] = json!("PATH");
    document["models"] = json!([model]);
    document["routes"][0]["model"] = json!("router");
    let path = write_config(root.path(), &document);
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let routes = active_routes(&active);
    let sources = gateway_sources(&active).await;
    document["probe"] = json!({"maxOutputTokens": 2048});
    write_config(root.path(), &document);
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        Some((&crate::ProbeScope::Every, &environment)),
        Some((&active, &sources, &routes)),
    )
    .await;
    assert!(candidate.is_none());
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Probe(problem) if problem.model == "router"
    )));
    assert_eq!(active.probe.max_output_tokens.get(), 1024);
    assert_eq!(vendor.requests.lock()[0]["max_tokens"], 2048);
}

#[tokio::test]
async fn a_probe_fragment_supplies_the_budget_to_directory_check() {
    let vendor = spawn_fake_vendor();
    let root = temporary();
    let directory = check_fixture(
        root.path(),
        "reviewer",
        &[
            (
                "vendor.yaml",
                models_fragment(json!([openrouter_model(
                    "router",
                    "vendor/accepted",
                    5_000
                )])),
            ),
            ("probe.yaml", json!({"probe": {"maxOutputTokens": 1536}})),
        ],
    );
    let report = probed(&directory, &crate::ProbeScope::Every, &vendor).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(vendor.requests.lock()[0]["max_tokens"], 1536);
}

#[tokio::test]
async fn an_empty_probe_block_uses_the_default_budget() {
    let vendor = spawn_fake_vendor();
    let root = temporary();
    let directory = check_fixture(
        root.path(),
        "reviewer",
        &[
            (
                "vendor.yaml",
                models_fragment(json!([openrouter_model(
                    "router",
                    "vendor/accepted",
                    5_000
                )])),
            ),
            ("probe.yaml", json!({"probe": {}})),
        ],
    );
    let report = probed(&directory, &crate::ProbeScope::Every, &vendor).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(vendor.requests.lock()[0]["max_tokens"], 1024);
}

#[tokio::test]
async fn zero_and_negative_probe_budgets_refuse_directory_check() {
    for value in [json!(0), json!(-1)] {
        let root = temporary();
        let directory = check_fixture(
            root.path(),
            "reviewer",
            &[("probe.yaml", json!({"probe": {"maxOutputTokens": value}}))],
        );
        let report = crate::check(&directory, None, None).await;
        assert!(
            report.problems.iter().any(|problem| matches!(
                problem,
                crate::GatewaydError::Config(ConfigError::Decode { .. })
            )),
            "{report:?}"
        );
    }
}

#[tokio::test]
async fn rebinding_an_unchanged_model_is_probed_but_unchanged_bindings_are_not() {
    let vendor = spawn_fake_vendor();
    let root = catalog_root();
    let mut document = document(root.path());
    document["models"] = json!([
        openrouter_model("first", "vendor/first", 5_000),
        openrouter_model("second", "vendor/second", 5_000)
    ]);
    document["routes"][0]["model"] = json!("first");
    let path = write_config(root.path(), &document);
    let live = root.path().join("live.json");
    fs::copy(&path, &live).unwrap();
    let scope = crate::ProbeScope::ChangedFrom(live);
    let report = probed(&path, &scope, &vendor).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(vendor.requests.lock().is_empty());
    document["models"][0]["description"] = json!("quick lookups");
    write_config(root.path(), &document);
    let report = probed(&path, &scope, &vendor).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(vendor.requests.lock().is_empty());
    document["routes"][0]["model"] = json!("second");
    write_config(root.path(), &document);
    let report = probed(&path, &scope, &vendor).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/second"]);
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 1);
}

#[tokio::test]
async fn an_incomplete_canary_tool_call_preserves_the_protocol_cause() {
    canary_result("vendor/incomplete", false).await;
}

#[tokio::test]
async fn catalog_rebinding_uses_the_active_routes_and_refuses_the_reload() {
    let vendor = spawn_fake_vendor();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: |variable| (variable == "PATH").then(|| PROBE_KEY.into()),
    };
    let root = temporary();
    let catalog = root.path().join("dekopon.yaml");
    fs::write(&catalog, catalog_text(true, Some("reasoning"))).unwrap();
    let mut document = document(root.path());
    let mut first = openrouter_model("first", "vendor/first", 5_000);
    first["apiKeyEnv"] = json!("PATH");
    first["classes"] = json!(["reasoning"]);
    let mut second = openrouter_model("second", "vendor/image-refused", 5_000);
    second["apiKeyEnv"] = json!("PATH");
    second["classes"] = json!(["vision"]);
    document["models"] = json!([first, second]);
    let path = write_config(root.path(), &document);
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let active_routes = active_routes(&active);
    let sources = gateway_sources(&active).await;
    fs::write(&catalog, catalog_text(true, Some("vision"))).unwrap();
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        Some((&crate::ProbeScope::Every, &environment)),
        Some((&active, &sources, &active_routes)),
    )
    .await;
    assert!(candidate.is_none());
    let [crate::GatewaydError::Probe(problem)] = report.problems.as_slice() else {
        panic!("{report:?}")
    };
    assert_eq!(problem.model, "second");
    assert_eq!(problem.routes, ["dev:reviewer"]);
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/image-refused"]);
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 1);
    assert_eq!(active_routes.serving("first"), ["dev:reviewer"]);
}

#[tokio::test]
async fn a_canary_deadline_names_the_model_and_routes() {
    let vendor = spawn_fake_vendor();
    let root = catalog_root();
    let mut document = document(root.path());
    document["models"] = json!([openrouter_model("router", "vendor/deadline", 100)]);
    document["routes"][0]["model"] = json!("router");
    let path = write_config(root.path(), &document);
    let report = probed(&path, &crate::ProbeScope::Every, &vendor).await;
    let [crate::GatewaydError::Probe(problem)] = report.problems.as_slice() else {
        panic!("{report:?}")
    };
    assert_eq!(problem.model, "router");
    assert_eq!(problem.routes, ["dev:reviewer"]);
    assert!(matches!(
        problem.source,
        crate::ProbeError::Vendor(InferenceError::DeadlineExceeded)
    ));
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 1);
}

#[tokio::test]
async fn canary_arguments_must_match_the_declared_tool() {
    canary_result("vendor/wrong-arguments", false).await;
}

#[tokio::test]
async fn a_text_only_model_passes_the_tool_canary_without_an_image() {
    let vendor = spawn_fake_vendor();
    let root = catalog_root();
    let mut document = document(root.path());
    let mut model = openrouter_model("router", "vendor/text-only", 5_000);
    model.as_object_mut().unwrap().remove("modalities");
    document["models"] = json!([model]);
    document["routes"][0]["model"] = json!("router");
    let path = write_config(root.path(), &document);
    let report = probed(&path, &crate::ProbeScope::Every, &vendor).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/text-only"]);
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 0);
    assert_eq!(
        vendor.requests.lock()[0]["messages"][1]["content"],
        "Confirm this text turn by calling canary."
    );
}

#[tokio::test]
async fn a_candidate_catalog_override_does_not_rebind_the_against_baseline() {
    let vendor = spawn_fake_vendor();
    let root = catalog_root();
    let candidate_catalog = root.path().join("candidate-agents.yaml");
    fs::write(&candidate_catalog, catalog_text(true, Some("vision"))).unwrap();
    let mut document = document(root.path());
    let mut first = openrouter_model("first", "vendor/first", 5_000);
    first["classes"] = json!(["reasoning"]);
    let mut second = openrouter_model("second", "vendor/image-refused", 5_000);
    second["classes"] = json!(["vision"]);
    document["models"] = json!([first, second]);
    let path = write_config(root.path(), &document);
    let live = root.path().join("live.json");
    fs::copy(&path, &live).unwrap();
    let environment = crate::probe::Vendor {
        openrouter_endpoint: Some(vendor.endpoint.clone()),
        environment: probe_environment,
    };
    let (_, report) = crate::load_candidate(
        &path,
        Some(&candidate_catalog),
        config::LoadMode::Check,
        Some((&crate::ProbeScope::ChangedFrom(live), &environment)),
    )
    .await;
    let [crate::GatewaydError::Probe(problem)] = report.problems.as_slice() else {
        panic!("{report:?}")
    };
    assert_eq!(problem.model, "second");
    assert_eq!(problem.routes, ["dev:reviewer"]);
    assert!(
        matches!(&problem.source, crate::ProbeError::Vendor(InferenceError::Provider(failure)) if failure.status == Some(400))
    );
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/image-refused"]);
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 1);
}

#[tokio::test]
async fn an_unloadable_baseline_catalog_probes_even_when_candidate_routes_fail() {
    let vendor = spawn_fake_vendor();
    let root = catalog_root();
    let mut document = document(root.path());
    document["models"] = json!([openrouter_model("router", "vendor/refused", 5_000)]);
    document["routes"][0]["model"] = json!("router");
    let path = write_config(root.path(), &document);
    document["catalogPath"] = json!(root.path().join("missing-catalog.yaml"));
    let live = root.path().join("live.json");
    fs::copy(&path, &live).unwrap();
    fs::write(&live, serde_json::to_vec(&document).unwrap()).unwrap();
    document["catalogPath"] = json!(root.path().join("dekopon.yaml"));
    document["routes"][0]["agent"] = json!("missing-agent");
    write_config(root.path(), &document);
    let report = probed(&path, &crate::ProbeScope::ChangedFrom(live), &vendor).await;
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| matches!(warning, crate::CheckWarning::BaselineRoutes { .. }))
    );
    assert_eq!(report.problems.len(), 2, "{report:?}");
    assert!(report.problems.iter().any(
        |problem| matches!(problem, crate::GatewaydError::Route(RouteError { problems })
        if matches!(problems.as_slice(), [RouteProblem::UnknownAgent { .. }]))
    ));
    assert!(report.problems.iter().any(|problem| matches!(problem, crate::GatewaydError::Probe(problem)
        if problem.model == "router" && matches!(&problem.source,
            crate::ProbeError::Vendor(InferenceError::Provider(failure)) if failure.status == Some(400)))));
    assert_eq!(vendor.asked.lock().as_slice(), ["vendor/refused"]);
    assert_eq!(vendor.requests.lock().len(), 1);
    assert_canary_request(&vendor.requests.lock()[0], 1);
}
