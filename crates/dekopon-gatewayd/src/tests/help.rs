use super::*;

pub(super) fn fs_component() -> Vec<u8> {
    fs_with_labels(None)
}

fn fs_with_labels(labels: Option<(&str, &str)>) -> Vec<u8> {
    let capability = |id: &str| {
        let mut entry = json!({"id": id, "description": id, "inputSchema": {"type": "object"}});
        if let Some((effect, risk)) = labels {
            entry["effect"] = json!(effect);
            entry["risk"] = json!(risk);
        }
        entry
    };
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "fs", "description": "Workspace files", "commandWords": ["fs"],
        "aliases": [{"name": "ls", "word": "fs", "args": ["ls"]}],
        "capabilities": [
            capability("fs.read"),
            capability("fs.write"),
        ]
    })
    .to_string();
    let help = json!({"outcome":"rendered", "stdout":"x".repeat(2049), "stderr":"", "status":0})
        .to_string();
    let write = r#"{"outcome":"proposed","capability":"fs.write","input":{}}"#;
    let hex = |text: &str| -> String { text.bytes().map(|byte| format!("\\{byte:02x}")).collect() };
    wat::parse_str(format!(
        r#"(component
            (core module $m
                (memory (export "memory") 1)
                (data (i32.const 64) "{manifest}")
                (data (i32.const 1024) "{help}")
                (data (i32.const 4096) "{write}")
                (global $next (mut i32) (i32.const 8192))
                (func (export "realloc") (param i32 i32 i32 i32) (result i32)
                    global.get $next global.get $next local.get 3 i32.add global.set $next)
                (func $answer (param i32 i32) (result i32)
                    i32.const 0 local.get 0 i32.store
                    i32.const 4 local.get 1 i32.store i32.const 0)
                (func (export "describe") (result i32)
                    i32.const 64 i32.const {manifest_len} call $answer)
                (func (export "invoke") (param i32 i32 i32 i32) (result i32) unreachable)
                (func (export "command") (param i32 i32 i32) (result i32)
                    local.get 0 i32.load i32.load8_u i32.const 119 i32.eq
                    if i32.const 4096 i32.const {write_len} call $answer return end
                    i32.const 1024 i32.const {help_len} call $answer))
            (core instance $i (instantiate $m))
            (alias core export $i "memory" (core memory $memory))
            (alias core export $i "realloc" (core func $realloc))
            (func (export "describe") (result string)
                (canon lift (core func $i "describe") (memory $memory)))
            (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
                (canon lift (core func $i "invoke") (memory $memory) (realloc $realloc)))
            (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
                (canon lift (core func $i "command") (memory $memory) (realloc $realloc))))"#,
        manifest = hex(&manifest), manifest_len = manifest.len(),
        help = hex(&help), help_len = help.len(),
        write = hex(write), write_len = write.len(),
    )).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn changing_manifest_labels_leaves_check_grants_and_the_prompt_unchanged() {
    let mut baseline = None;
    for labels in [
        None,
        Some(("read-only", "Low")),
        Some(("external-write", "High")),
    ] {
        let directory = temporary();
        let root = directory.path().canonicalize().unwrap();
        let component = root.join("fs.wasm");
        write_source(&component, fs_with_labels(labels));
        let config = json!({
            "providers": [component],
            "principals": {"alice":{"subjects":["drn:slack:user:t0123abc:u9xyz"]}},
            "actionGroups": {"files:allowed": ["fs.read"]},
            "capabilities":{"fs":{"constraints":{"timeoutMs":30000},
                "capabilities":{"fs.read":{}, "fs.write":{}}}}
        });
        let policy = r#"
            @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
            @id("files") permit(principal, action in Dekopon::Action::"files:allowed", resource);
        "#;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (broker, task) = start_chat_broker(&root, policy, config, stopped).await;
        let route = participants::shared_route();
        let speaker = participants::speaker(9, "Check files");
        let claim = Attestation::for_subject(speaker.subject.clone(), route.agent.clone());
        let leg = dekopon_agent::BrokerLeg::connect(broker.leg_client().unwrap(), Some(claim))
            .await
            .unwrap();
        let grants = leg.effective_capabilities();
        assert_eq!(
            grants
                .iter()
                .map(|grant| grant.id.as_str())
                .collect::<Vec<_>>(),
            ["fs.read"]
        );
        let models = ModelScript::new([answer("Done")]);
        run_settled(
            runner(broker, Arc::clone(&models), 1),
            route,
            speaker,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        stop.send(()).unwrap();
        task.await.unwrap();
        let check = dekopon_brokerd::check(root.join("broker.json"), None, None).await;
        assert!(check.problems.is_empty(), "{check:?}");
        let tools = models.tools.lock()[0]
            .iter()
            .map(|tool| tool.description.clone())
            .collect::<Vec<_>>();
        let observed = (
            check.policy_digest.unwrap(),
            grants,
            models.prompt(0),
            tools,
        );
        if let Some(expected) = &baseline {
            assert_eq!(expected, &observed);
        } else {
            baseline = Some(observed);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_request_bounds_each_grants_page_and_a_typed_help_prints_it_whole() {
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let component = root.join("fs.wasm");
    write_source(&component, fs_component());
    let config = json!({
        "providers": [component],
        "principals": {
            "alice":{"subjects":["drn:slack:user:t0123abc:u9xyz"]},
            "bob":{"subjects":["drn:slack:user:t0123abc:u8xyz"]},
            "writer":{"subjects":["drn:slack:user:t0123abc:u7xyz"]}
        },
        "capabilities":{"fs":{"constraints":{"timeoutMs":30000},
            "capabilities":{"fs.read":{}, "fs.write":{}}}}
    });
    let policy = r#"
        @id("all") permit(principal, action, resource);
        @id("read-only") forbid(principal, action == Dekopon::Action::"fs.write", resource)
            unless { principal == Dekopon::Principal::"writer" };
    "#;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(&root, policy, config, stopped).await;
    let senders = [9, 7, 8, 9];
    let models = ModelScript::new(
        senders
            .iter()
            .flat_map(|_| [script_call("fs --help"), answer("Done")])
            .chain([script_call("fs write"), answer("Refused")]),
    );
    let runner = runner(broker, Arc::clone(&models), 1);
    for (turn, sender) in senders.into_iter().chain([9]).enumerate() {
        let mut message = participants::speaker(sender, "Check files");
        message.message_id = MessageId::Native(format!("1700000000.{turn:06}"));
        run_settled(
            Arc::clone(&runner),
            participants::shared_route(),
            message,
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    stop.send(()).unwrap();
    task.await.unwrap();

    let tools = models.tools.lock();
    let mut descriptions = Vec::new();
    for (turn, sender) in senders.into_iter().enumerate() {
        let description = &tools[turn * 2]
            .iter()
            .find(|tool| tool.name == "bash")
            .unwrap()
            .description;
        assert!(description.contains("`> NAME` files last one script."));
        assert_eq!(description.contains("fs put"), sender == 7);
        let suffix = if sender == 7 {
            assert!(!description.contains("not granted in this chat"));
            ""
        } else {
            "\nIn this plugin but not granted in this chat: fs.write."
        };
        let page = format!(
            "{}\n[--help truncated at 2048 bytes]{suffix}",
            "x".repeat(2048)
        );
        assert!(description.contains(&format!("--help for `fs`:\n{page}")));
        let alias = "`ls` runs `fs ls`.\n\n";
        let alias_page = format!(
            "{alias}{}\n[--help truncated at 2048 bytes]{suffix}",
            "x".repeat(2048 - alias.len())
        );
        assert!(description.contains(&format!("--help for `ls`:\n{alias_page}")));
        assert_eq!(
            tool_message(&models, turn * 2 + 1),
            format!("{}{suffix}\n[exit code: 0]", "x".repeat(2049))
        );
        descriptions.push(description);
    }
    assert_eq!(descriptions[0], descriptions[2]);
    assert_eq!(descriptions[0], descriptions[3]);

    assert_eq!(
        tool_message(&models, senders.len() * 2 + 1),
        "dekopon-shell: fs: fs.write isn't granted in this chat. Granted here: fs.read. `fs --help` shows command syntax.\n[exit code: 127]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_sends_the_consoles_tool_text_and_adds_only_status_words() {
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let component = root.join("fs.wasm");
    write_source(&component, fs_component());
    let config = json!({
        "providers": [component, private_provider(&root, "gateway-actions-provider.wasm")],
        "principals": {"alice":{"subjects":["drn:slack:user:t0123abc:u9xyz"]}},
        "capabilities":{
            "fs":{"constraints":{"timeoutMs":30000},
                "capabilities":{"fs.read":{}, "fs.write":{}}},
            "gateway-actions":{"constraints":{"timeoutMs":30000},
                "capabilities":{"gateway-actions.ask":{}, "gateway-actions.list-wakes":{}}},
        }
    });
    let policy = r#"@id("all") permit(principal, action, resource);"#;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(&root, policy, config, stopped).await;
    let models = ModelScript::new([answer("Done")]);
    let runner = runner(broker.clone(), Arc::clone(&models), 1);
    let route = participants::shared_route();
    let speaker = participants::speaker(9, "Check files");
    let options = dekopon_tui::ConsoleOptions::new(
        speaker.subject.name().clone(),
        dekopon_test_support::shell_threads(),
    );
    let agent = route.agent.clone();
    run_settled(runner, route, speaker, Arc::new(RecordingDriver::default())).await;
    let console = dekopon_tui::script::tool_text(broker.leg_client().unwrap(), &options, agent)
        .await
        .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap();

    for text in [
        "`CMD | fs put NAME`",
        "--help for `fs`:",
        "--help for `ask`:",
        "--help for `wake`:",
    ] {
        assert!(console.contains(text), "{text}: {console}");
    }
    let tools = models.tools.lock();
    let turn = tools[0].iter().find(|tool| tool.name == "bash").unwrap();
    let added = turn.description.strip_prefix(&console).unwrap_or_else(|| {
        panic!(
            "a turn sends:\n{}\nthe console prints:\n{console}",
            turn.description
        )
    });
    for paragraph in added.split("\n\n").filter(|text| !text.is_empty()) {
        assert!(
            paragraph.starts_with("`progress ")
                || paragraph.starts_with("The person watches a card"),
            "{paragraph}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_speakers_share_one_tool_page_and_each_types_help_for_their_own_logins() {
    const HOST: &str = "api.example.com";
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let secret = |name: &str, path: &str| {
        json!({
            "drn": format!("drn:secret:tracker/{name}"),
            "source": {"kind": "secureFile", "path": root.join("token")},
            "destinations": [HOST],
            "bindings": [{
                "id": name, "capabilities": ["http-probe.fetch"], "sink": "httpBearer",
                "allowedHosts": [HOST], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": path}],
            }],
        })
    };
    let map = json!({
        "apiVersion": dekopon_brokerd::SECRET_MAP_API_VERSION,
        "mapRevision": "help-fixture",
        "secrets": [secret("support", "/v1/tickets"), secret("audit", "/v1/audit")],
    });
    publish_file(&root.join("token"), b"tracker-fixture-token");
    publish_file(
        &root.join("secrets.json"),
        &serde_json::to_vec(&map).unwrap(),
    );
    let config = json!({
        "providers": [private_provider(&root, "http-probe-provider.wasm")],
        "secretMapPath": root.join("secrets.json"),
        "principals": {
            "alice": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]},
            "bob": {"subjects": ["drn:slack:user:t0123abc:u8xyz"]},
        },
        "agents": {"reviewer": {"credentials": {"http-probe": {
            "pick": ["drn:secret:tracker/support", "drn:secret:tracker/audit"],
        }}}},
        "capabilities": {"http-probe": {
            "constraints": {"timeoutMs": 30000, "http": {
                "allowedHosts": [HOST], "allowedMethods": ["GET"], "maxRequests": 1,
                "maxRequestBytes": 1024, "maxResponseBytes": 1024,
            }},
            "capabilities": {"http-probe.fetch": {}},
        }},
    });
    let policy = r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("fetch") permit(principal, action == Dekopon::Action::"http-probe.fetch", resource);
        @id("alices") permit(principal == Dekopon::Principal::"alice",
            action == Dekopon::Action::"secret.use",
            resource == Dekopon::Secret::"drn:secret:tracker/support");
        @id("bobs") permit(principal == Dekopon::Principal::"bob",
            action == Dekopon::Action::"secret.use",
            resource == Dekopon::Secret::"drn:secret:tracker/audit");
    "#;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(&root, policy, config, stopped).await;
    let speakers = [
        (
            9,
            "support  used when you name none    GET api.example.com/v1/tickets",
        ),
        (
            8,
            "audit  used when you name none    GET api.example.com/v1/audit",
        ),
    ];
    let models = ModelScript::new(
        speakers
            .iter()
            .flat_map(|_| [script_call("httpprobe --help"), answer("Done")]),
    );
    let runner = runner(broker, Arc::clone(&models), 1);
    for (turn, (speaker, _)) in speakers.iter().enumerate() {
        let mut message = participants::speaker(*speaker, "Which logins do you hold?");
        message.message_id = MessageId::Native(format!("1700000000.{turn:06}"));
        run_settled(
            Arc::clone(&runner),
            participants::shared_route(),
            message,
            Arc::new(RecordingDriver::default()),
        )
        .await;
    }
    stop.send(()).unwrap();
    task.await.unwrap();

    let tools = models.tools.lock();
    let page = |turn: usize| {
        let tool = tools[turn * 2].iter().find(|tool| tool.name == "bash");
        tool.unwrap().description.as_str()
    };
    assert_eq!(page(0), page(1));
    assert!(page(0).contains("`--help` lists the logins you hold for this command."));
    assert!(!page(0).contains("drn:secret:tracker"), "{}", page(0));
    for (turn, (_, own)) in speakers.iter().enumerate() {
        let printed = tool_message(&models, turn * 2 + 1);
        assert!(
            printed.ends_with(&format!(
                "Logins you hold for `httpprobe`. The broker sends them; you never see a key.\n  \
                 drn:secret:tracker/{own}\n[exit code: 0]"
            )),
            "{printed}"
        );
        assert_eq!(
            printed.matches("drn:secret:tracker").count(),
            1,
            "{printed}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_or_job_pins_its_workspace_between_broker_calls() {
    check_workspace_hold(Session::Turn).await;
    check_workspace_hold(Session::Job).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_surviving_leg_prevents_reclaim_before_and_after_its_next_call() {
    check_workspace_hold(Session::Restart).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unread_capabilities_reply_pins_opened_files_across_restart_and_sweep() {
    check_workspace_hold(Session::Pending).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_smoke_console_pins_the_resolved_workspace_until_disconnect() {
    check_workspace_hold(Session::Smoke).await;
    check_workspace_hold(Session::SmokeRestart).await;
}

#[derive(Clone, Copy)]
enum Session {
    Turn,
    Job,
    Restart,
    Pending,
    Smoke,
    SmokeRestart,
}

async fn check_workspace_hold(session: Session) {
    use crate::children::tests::{SUBJECT, claim, direct};
    use dekopon_agent::{BrokerLeg, session_trace_parent};
    use dekopon_broker_protocol::{ChatTransportKind, ClientError, ERROR_STORAGE_QUOTA, Trigger};
    use std::os::fd::AsFd as _;

    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let component = root.join("fs.wasm");
    write_source(&component, fs_component());
    let mut storage = json!(dekopon_storage_host::StorageLimits::default());
    storage["rootPath"] = json!(root.join("storage"));
    storage["fs"]["reclaimBudgetBytes"] = json!(2);
    let config = json!({
        "providers": [component],
        "principals": {"alice":{"subjects":[SUBJECT]}},
        "storage": storage,
        "capabilities":{"fs":{"constraints":{"timeoutMs":30000},
            "capabilities":{"fs.read":{"constraints":{"storage":{
                "interface":"workspace","access":"read-only","scope":"shared-conversation"
            }}}, "fs.write":{}}}}
    });
    let start = |stopped| {
        start_chat_broker(
            &root,
            r#"@id("all") permit(principal, action, resource);"#,
            config.clone(),
            stopped,
        )
    };
    let (mut stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, mut task) = start(stopped).await;
    let client = broker.leg_client().unwrap();
    let source = tempfile::tempfile().unwrap();
    source.set_len(2).unwrap();
    let save = |claim: &Attestation, name: &str, bytes| {
        client.spool_output(
            claim.clone(),
            session_trace_parent(),
            name.into(),
            source.as_fd(),
            bytes,
        )
    };
    {
        let mut first = claim(
            "reviewer",
            ChatTransportKind::Local,
            direct("d123abc"),
            None,
        );
        let scope = first.scope.as_mut().unwrap();
        match session {
            Session::Turn | Session::Restart | Session::Pending => scope.trigger = Trigger::Message,
            Session::Job => scope.trigger = Trigger::Job,
            Session::Smoke | Session::SmokeRestart => {
                scope.transport = "console-smoke".parse().unwrap();
                scope.conversation = direct("console-smoke");
            }
        }
        let second = claim(
            "reviewer",
            ChatTransportKind::Local,
            direct("d456def"),
            None,
        );
        let (leg, pending) = if let Session::Pending = session {
            let mut socket = tokio::net::UnixStream::connect(&broker.socket_path)
                .await
                .unwrap();
            dekopon_broker_protocol::write_frame(
                &mut socket,
                &RequestEnvelope::capabilities(Some(first.clone()), None),
                broker.frame,
            )
            .await
            .unwrap();
            tokio::time::timeout(Duration::from_secs(10), socket.readable())
                .await
                .unwrap()
                .unwrap();
            (None, Some(DescriptorStream::new(socket)))
        } else {
            let leg = BrokerLeg::connect(client.clone(), Some(first.clone()))
                .await
                .unwrap();
            (Some(leg), None)
        };
        save(&first, "first", 1).await.unwrap();
        if let Session::Restart | Session::SmokeRestart | Session::Pending = session {
            stop.send(()).unwrap();
            task.await.unwrap();
            check_startup_sweep(&root);
            let (next, stopped) = tokio::sync::oneshot::channel();
            (_, task) = start(stopped).await;
            stop = next;
        }
        assert!(
            matches!(save(&second, "other", 2).await, Err(ClientError::Remote { code, .. }) if code == ERROR_STORAGE_QUOTA)
        );
        let lease = if let Some(mut stream) = pending {
            let (reply, mut leases) = stream
                .read_frame::<ResponseEnvelope>(broker.frame)
                .await
                .unwrap();
            assert!(matches!(
                reply.response,
                dekopon_broker_protocol::BrokerResponse::Capabilities {
                    workspace_lease: true,
                    ..
                }
            ));
            assert_eq!(leases.len(), 1);
            leases.pop()
        } else {
            None
        };
        save(&first, "next", 1).await.unwrap();
        assert!(
            matches!(save(&second, "other", 1).await, Err(ClientError::Remote { code, .. }) if code == ERROR_STORAGE_QUOTA)
        );
        drop((leg, lease));
        // The hold is a file lock, so it lasts until every copy of its descriptor closes, one inherited by a starting child process included.
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Err(error) = save(&second, "other", 2).await {
                assert!(
                    matches!(&error, ClientError::Remote { code, .. } if code == ERROR_STORAGE_QUOTA),
                    "{error:?}"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the dropped hold makes room");
    }
    stop.send(()).unwrap();
    task.await.unwrap();
}

fn check_startup_sweep(root: &Path) {
    use dekopon_capability::StorageRetention;
    use dekopon_storage_host::{PoolIsolation, RetentionPolicies, StorageHost, StorageLimits};

    let host = StorageHost::open(root.join("storage"), StorageLimits::default()).unwrap();
    let mut policies = RetentionPolicies::new();
    policies.workspace.insert(
        PoolIsolation::Shared,
        StorageRetention::IdleTtl(Duration::ZERO),
    );
    let summary = host.sweep(&policies).unwrap();
    assert_eq!(
        (summary.examined, summary.skipped, summary.errors),
        (1, 1, 0)
    );
    assert_eq!(host.workspace_used_bytes(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_command_lists_only_the_speakers_grants_and_the_next_command_runs() {
    let directory = temporary();
    let config = json!({
        "providers": [private_provider(directory.path(), "cli-probe-provider.wasm")],
        "principals": {
            "alice":{"subjects":["drn:slack:user:t0123abc:u9xyz"]},
            "bob":{"subjects":["drn:slack:user:t0123abc:u8xyz"]}
        },
        "capabilities":{"cli-probe":{"constraints":{"timeoutMs":30000},
            "capabilities":{"cli-probe.upper":{}, "cli-probe.count":{}, "cli-probe.reverse":{}}}}
    });
    let policy = r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("upper") permit(principal, action == Dekopon::Action::"cli-probe.upper", resource);
        @id("count") permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"cli-probe.count", resource);
    "#;
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(directory.path(), policy, config, stopped).await;
    for (sender, granted) in [
        (9, "cli-probe.count, cli-probe.upper"),
        (8, "cli-probe.upper"),
    ] {
        let models = ModelScript::new([
            script_call("probe reverse --text hello"),
            script_call("probe upper --text hello"),
            answer("Done"),
        ]);
        run_settled(
            runner(broker.clone(), Arc::clone(&models), 1),
            participants::shared_route(),
            participants::speaker(sender, "Transform hello"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        assert_eq!(
            tool_message(&models, 1),
            format!(
                "dekopon-shell: probe: cli-probe.reverse isn't granted in this chat. Granted here: {granted}. `probe --help` shows command syntax.\n[exit code: 127]"
            )
        );
        assert_eq!(
            tool_message(&models, 2),
            "{\"text\":\"HELLO\"}\n[exit code: 0]"
        );
    }
    stop.send(()).unwrap();
    task.await.unwrap();
}
