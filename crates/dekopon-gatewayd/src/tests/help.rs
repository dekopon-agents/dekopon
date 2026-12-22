use super::*;

fn fs_component() -> Vec<u8> {
    use dekopon_capability::EffectKind;

    let capability = |id: &str, effect: EffectKind| {
        json!({"id": id, "description": id, "effect": effect, "risk": "Low",
            "inputSchema": {"type": "object"}})
    };
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "fs", "description": "Workspace files", "commandWords": ["fs"],
        "aliases": [{"name": "ls", "word": "fs", "args": ["ls"]}],
        "capabilities": [
            capability("fs.read", EffectKind::ReadOnly),
            capability("fs.write", EffectKind::LocalWrite),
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
async fn the_first_request_and_shell_share_the_bounded_page_for_each_grant() {
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let component = root.join("fs.wasm");
    fs::write(&component, fs_component()).unwrap();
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
            format!("{page}\n[exit code: 0]")
        );
        descriptions.push(description);
    }
    assert_eq!(descriptions[0], descriptions[2]);
    assert_eq!(descriptions[0], descriptions[3]);

    assert_eq!(
        tool_message(&models, senders.len() * 2 + 1),
        "dekopon-shell: fs: requires capability fs.write, which is not granted in this session\n[exit code: 127]"
    );
}
