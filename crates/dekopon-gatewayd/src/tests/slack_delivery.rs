use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn slack_delivers_the_whole_model_answer_with_one_final_footer() {
    let long = format!("{}UNIQUE-MIDDLE!{}", "a".repeat(11_100), "b".repeat(11_100));
    assert_eq!(long.len(), 22_214);
    for (text, count) in [
        ("😸".repeat(12_000), 1),
        (long, 2),
        ("1.\n".repeat(4_000), 2),
        (
            format!("{}1.\n{}\nmore", "x".repeat(12_000), "b".repeat(11_996)),
            4,
        ),
        (format!("{}\n", "x".repeat(12_000)), 2),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer(&text)]);
        let api = spawn_http_mock(slack_handler(Vec::new()));
        let mut inbound = message("write a lot");
        inbound.reply = ReplyTarget::Slack {
            channel: "C1".into(),
            thread_ts: Some("1700000000.000001".into()),
        };
        run_session(
            runner(broker, Arc::clone(&models), 4),
            route(model_config()),
            inbound,
            slack(&api.base).driver(),
        )
        .await;

        assert_eq!(models.requests(), 1);
        let calls = api.calls();
        assert_eq!(calls.len(), count);
        let mut received = String::new();
        for (index, (path, body)) in calls.iter().enumerate() {
            assert_eq!(path, "/api/chat.postMessage");
            let post: Value = serde_json::from_str(body).unwrap();
            assert_eq!(post["channel"], "C1");
            assert_eq!(post["thread_ts"], "1700000000.000001");
            assert_eq!(post["blocks"][0]["type"], "markdown");
            let rendered = post["blocks"][0]["text"].as_str().unwrap();
            assert!(rendered.chars().count() <= 12_000);
            let part = post["text"].as_str().unwrap();
            assert!(!part.trim().is_empty());
            let expected: String = part
                .split_inclusive('\n')
                .map(|line| if line == "1.\n" { "1\\.\n" } else { line })
                .collect();
            assert_eq!(rendered, expected);
            received.push_str(part);
            let blocks = post["blocks"].as_array().unwrap();
            if index + 1 == count {
                assert_eq!(blocks.len(), 2);
                assert_eq!(blocks[1]["type"], "context");
            } else {
                assert_eq!(blocks.len(), 1);
            }
        }
        assert_eq!(received, text);
    }
}

#[tokio::test]
async fn slack_delivers_even_an_answer_too_large_for_a_broker_memory_record() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), vec![memory_surface_response()]).await;
    let text = "😸".repeat(18_000);
    let api = spawn_http_mock(slack_handler(Vec::new()));
    let (capture, _subscriber) = capture_spans();
    run_session(
        runner(broker, ModelScript::new([answer(&text)]), 4),
        route(model_config()),
        owned_slack_message("write a lot", false),
        slack(&api.base).driver(),
    )
    .await;
    let mut received = String::new();
    for (path, body) in api.calls() {
        assert_eq!(path, "/api/chat.postMessage");
        let post: Value = serde_json::from_str(&body).unwrap();
        received.push_str(post["text"].as_str().unwrap());
    }
    assert_eq!(received, text);
    assert_eq!(capability_listings(&mut observed), 1);
    let trace = capture.text();
    assert!(trace.contains("gateway_memory_record_skipped"));
    assert!(trace.contains("error.type=turn-too-large"));
    assert!(trace.contains("outcome=\"answered\""));
}

#[tokio::test]
async fn slack_reopens_fenced_code_in_each_message() {
    let api = spawn_http_mock(slack_handler(Vec::new()));
    let code = "let value = 1;\n".repeat(1800);
    slack(&api.base)
        .driver()
        .reply(
            &ReplyTarget::Slack {
                channel: "D1".into(),
                thread_ts: None,
            },
            OutboundReply::text(format!("```rust\n{code}```")),
        )
        .await
        .unwrap();
    let mut received = String::new();
    let calls = api.calls();
    assert!(calls.len() > 1);
    for (_, body) in calls {
        let post: Value = serde_json::from_str(&body).unwrap();
        assert!(post.get("thread_ts").is_none());
        let text = post["blocks"][0]["text"].as_str().unwrap();
        assert!(text.chars().count() <= 12_000);
        received.push_str(
            text.strip_prefix("```rust\n")
                .unwrap()
                .strip_suffix("```")
                .unwrap(),
        );
    }
    assert_eq!(received, code);
}

#[tokio::test]
async fn slack_tells_the_next_turn_what_became_of_an_answer_it_could_not_confirm() {
    let answer_text = "NEVER-SEEN\n\n| left | right |\n| --- | --- |\n| a | b |\n";
    for (case, line, notice) in [
        (
            "refused",
            "I couldn't deliver my answer.",
            "[gateway: Your previous answer was not delivered (Slack said msg_too_long). The person has not seen it.]",
        ),
        (
            "lost",
            "I may not have delivered my answer.",
            "[gateway: Your previous answer may not have been delivered (Slack said http-503). The person may have seen it.]",
        ),
        (
            "internal",
            "I may not have delivered my answer.",
            "[gateway: Your previous answer may not have been delivered (Slack said internal_error). The person may have seen it.]",
        ),
        (
            "no-ts",
            "I may not have delivered my answer.",
            "[gateway: Your previous answer may not have been delivered (response). The person may have seen it.]",
        ),
        (
            "unreachable",
            "I couldn't deliver my answer.",
            "[gateway: Your previous answer was not delivered (request). The person has not seen it.]",
        ),
        (
            "stop-line-refused",
            crate::session::EMPTY_ANSWER_REPLY,
            "[gateway: the previous turn stopped before answering: the model returned an empty answer. Capability calls already made were not undone.]",
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
        let first_answer = if case == "stop-line-refused" {
            ""
        } else {
            answer_text
        };
        let models = ModelScript::new([answer(first_answer), answer("second answer")]);
        let runner = runner(broker, Arc::clone(&models), 4);
        let route = persistent_route(model_config(), window());
        let posts = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&posts);
        let endpoint = if case == "unreachable" {
            "http://127.0.0.1:1".to_owned()
        } else {
            serve_http(move |path, _, body| {
                let post: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                let (status, response) = match path {
                    "/api/chat.postMessage" => {
                        recorded.lock().push(post.clone());
                        let answer = post["text"]
                            .as_str()
                            .unwrap_or_default()
                            .contains("NEVER-SEEN");
                        match (case, answer, post.get("blocks").is_some()) {
                            ("refused", true, true) => {
                                (200, json!({"ok": false, "error": "invalid_blocks"}))
                            }
                            ("refused", true, false) => {
                                (200, json!({"ok": false, "error": "msg_too_long"}))
                            }
                            ("lost", true, _) => (503, json!({"ok": false})),
                            ("internal", true, _) => {
                                (200, json!({"ok": false, "error": "internal_error"}))
                            }
                            ("no-ts", true, _) => {
                                (200, json!({"ok": true, "channel": post["channel"]}))
                            }
                            ("stop-line-refused", _, _) => {
                                (200, json!({"ok": false, "error": "msg_too_long"}))
                            }
                            _ => (
                                200,
                                json!({"ok": true, "channel": post["channel"], "ts": "1700000000.000100"}),
                            ),
                        }
                    }
                    _ => (200, json!({"ok": true})),
                };
                let body = response.to_string();
                format!(
                    "HTTP/1.1 {status} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .into_bytes()
            })
        };
        let mut first = message("first question");
        first.reply = ReplyTarget::Slack {
            channel: "C1".into(),
            thread_ts: Some("1700000000.000001".into()),
        };
        run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            slack(&endpoint).driver(),
        )
        .await;
        run_session(
            Arc::clone(&runner),
            route,
            message("second question"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let prompt = models.prompt(1);
        assert_eq!(
            prompt.last().unwrap().1,
            format!("[gateway: unmapped participant]\n{notice}\nsecond question"),
            "{case}"
        );
        assert!(
            prompt.iter().all(|(_, text)| !text.contains("NEVER-SEEN")),
            "{case}: the conversation keeps no text of the answer"
        );
        let posts = posts.lock();
        let shown: Vec<_> = posts
            .iter()
            .filter_map(|post| post["text"].as_str())
            .filter(|text| !text.contains("NEVER-SEEN"))
            .collect();
        match case {
            "refused" => {
                assert_eq!(shown, [line], "{case}");
                assert_eq!(posts.len(), 3, "{case}: formatted, plain, then the line");
            }
            "lost" | "internal" | "no-ts" => {
                assert_eq!(shown, [line], "{case}");
                assert_eq!(posts.len(), 2, "{case}: one try, then the line");
            }
            "stop-line-refused" => {
                assert_eq!(shown, [line], "{case}: the stop line, and no second line");
            }
            _ => assert!(
                posts.is_empty(),
                "{case}: even the line could not be posted"
            ),
        }
    }
}

#[tokio::test]
async fn a_slack_429_delays_the_identical_answer_once_without_reply_failure() {
    use tokio::io::AsyncWriteExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback Slack stand-in");
    let endpoint = format!("http://{}", listener.local_addr().expect("bound address"));
    let server = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(10), async move {
            let mut requests = Vec::new();
            let mut deliveries = 0;
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.expect("post connects");
                let (path, _, body) = read_http_request_parts(&mut stream)
                    .await
                    .expect("complete post");
                assert_eq!(path, "/api/chat.postMessage");
                requests.push((body, Instant::now()));
                let (status, headers, body) = if attempt == 0 {
                    ("429 Too Many Requests", "Retry-After: 1\r\n", json!({"ok": false}))
                } else {
                    deliveries += 1;
                    ("200 OK", "", json!({"ok": true, "channel": "C1", "ts": "1700000000.000100"}))
                };
                let body = body.to_string();
                let response = format!(
                    "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.expect("response writes");
            }
            (requests, deliveries)
        }).await.expect("stand-in finishes within ten seconds")
    });
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("answer-payload-sentinel")]);
    let mut inbound = message("question-payload-sentinel");
    inbound.reply = ReplyTarget::Slack {
        channel: "C1".into(),
        thread_ts: Some("1700000000.000001".into()),
    };
    let (capture, _subscriber) = capture_spans();
    tokio::time::timeout(
        Duration::from_secs(10),
        run_session(
            runner(broker, models, 4),
            route(model_config()),
            inbound,
            slack(&endpoint).driver(),
        ),
    )
    .await
    .expect("session finishes within ten seconds");
    let (requests, deliveries) = server.await.expect("stand-in joins");
    assert_eq!(deliveries, 1);
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].0, requests[1].0,
        "retry preserves the whole post"
    );
    assert!(requests[1].1.duration_since(requests[0].1) >= Duration::from_secs(1));
    let recorded = capture.text();
    assert!(recorded.contains("outcome=\"answered\""), "{recorded}");
    assert!(!recorded.contains("reply-failed"), "{recorded}");
    assert_eq!(recorded.matches("gateway_reply_rate_limited").count(), 1);
    assert!(recorded.contains("retry_after_seconds=1"), "{recorded}");
    assert!(recorded.contains("question-payload-sentinel"), "{recorded}");
    assert!(!recorded.contains("bot-token"), "{recorded}");
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_and_telegram_never_accept_non_success_http_statuses() {
    let slack_http = spawn_raw_http_mock(|_| {
        (
            500,
            "application/json",
            br#"{"ok":true,"channel":"d0123abc","ts":"1712345678.000100"}"#.to_vec(),
        )
    });
    let slack = slack(&slack_http.base).driver();
    assert!(
        slack
            .reply(
                &ReplyTarget::Slack {
                    channel: "d0123abc".to_owned(),
                    thread_ts: None,
                },
                OutboundReply::text("answer"),
            )
            .await
            .is_err()
    );

    let telegram_http = spawn_raw_http_mock(|_| {
        (
            500,
            "application/json",
            br#"{"ok":true,"result":{"message_id":7,"chat":{"id":42}}}"#.to_vec(),
        )
    });
    let telegram = telegram(&telegram_http.base).driver();
    assert!(
        telegram
            .reply(
                &ReplyTarget::Telegram {
                    chat_id: 42,
                    reply_to: None,
                    message_thread_id: None,
                },
                OutboundReply::text("answer"),
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_question_slack_refuses_is_reported_to_the_person_and_named_to_the_next_turn() {
    for (error, line, notice) in [
        (
            "not_in_channel",
            "I couldn't deliver my answer.",
            r#"[gateway: Your previous answer was not delivered (it was the question "Which format?"; Slack said not_in_channel). The person has not seen it.]"#,
        ),
        (
            "internal_error",
            "I may not have delivered my answer.",
            r#"[gateway: Your previous answer may not have been delivered (it was the question "Which format?"; Slack said internal_error). The person may have seen it.]"#,
        ),
    ] {
        let directory = temporary();
        let (broker, _) = host_action_responses(
            directory.path(),
            listings(2, &["cli-probe.upper"]),
            &["gateway-actions.ask"],
        )
        .await;
        let models = ModelScript::new([
            script_call("ask 'Which format?' Text JSON"),
            answer("second answer"),
        ]);
        let runner = runner(broker, Arc::clone(&models), 4);
        let route = persistent_route(model_config(), window());
        let http = spawn_http_mock(move |path, body| {
            if path == "/api/chat.postMessage" && body.contains("dekopon-answer-0") {
                json!({"ok": false, "error": error})
            } else {
                json!({"ok": true, "channel": "C1", "ts": "1700000000.000100"})
            }
        });
        let mut first = message("first question");
        first.reply = ReplyTarget::Slack {
            channel: "C1".into(),
            thread_ts: Some("1700000000.000001".into()),
        };
        first.liveness = Some(LivenessTarget::Slack {
            channel_id: "C1".into(),
            thread_ts: "1700000000.000001".into(),
            message_ts: "1700000000.000001".into(),
            initiator_user_id: "U1".into(),
            conversation_id: first.conversation.key(),
        });
        run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            slack(&http.base).driver(),
        )
        .await;
        run_session(
            runner,
            route,
            message("second question"),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        assert_eq!(
            models.prompt(1).last().unwrap().1,
            format!("[gateway: unmapped participant]\n{notice}\nsecond question")
        );
        let shown = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.postMessage" || path == "/api/chat.update")
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .filter(|body| body["text"] == line)
            .count();
        assert_eq!(shown, 1, "{error}: {:?}", http.calls());
    }
}
