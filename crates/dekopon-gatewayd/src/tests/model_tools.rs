use super::*;

fn read_skill(name: &str) -> AssistantTurn {
    tool_call(
        &format!("skill-{name}"),
        SKILL_TOOL_NAME,
        json!({"name": name}),
    )
}

fn assert_skill_tool(models: &ModelScript, names: &[&str]) {
    let requests = models.tools.lock();
    let mut tools = requests.iter().map(|tools| {
        tools
            .iter()
            .find(|tool| tool.name == SKILL_TOOL_NAME)
            .unwrap()
    });
    let first = tools.next().unwrap();
    assert_eq!(first.parameters["properties"]["name"]["enum"], json!(names));
    let bytes = serde_json::to_vec(first).unwrap();
    for tool in tools {
        assert_eq!(serde_json::to_vec(tool).unwrap(), bytes);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_reminder_and_job_turns_offer_the_same_base_tools() {
    let mut builtins = None;
    for message_id in [
        message("chat").message_id,
        MessageId::Wake {
            due: std::time::SystemTime::now(),
            id: dekopon_agent::wake::WakeId(42),
            notice: "scheduled".into(),
            origin: crate::wake::WakeOrigin::Scheduled,
            owed: crate::wake::Owed::Turn,
            turn: crate::wake::WakeTurn::default(),
        },
        MessageId::Job {
            withdrawn: dekopon_process::CancelSignal::never(),
            origin: crate::session::JobOrigin::live(&journal_route(), &message("")),
            receipt: None,
            id: dekopon_process::JobId::new(9),
            agent: "reviewer".parse().unwrap(),
            ended: SystemTime::now(),
            owed: crate::wake::Owed::Turn,
        },
    ] {
        let directory = temporary();
        let (broker, _observed) = host_action_responses(
            directory.path(),
            listings(1, &["cli-probe.upper"]),
            &[crate::wake::DELIVER_WAKE_CAPABILITY],
        )
        .await;
        let models = ModelScript::new([answer("done")]);
        run_session(
            runner(broker, Arc::clone(&models), 1),
            route(model_config()),
            InboundMessage {
                message_id,
                ..message("hello")
            },
            Arc::new(RecordingDriver::default()),
        )
        .await;
        assert_eq!(
            models.tool_names(0),
            [
                "bash",
                IMPROVEMENT_TOOL_NAME,
                "drop_unsent_reply",
                "fetch_chat_asset"
            ]
        );
        let tools = models.tools.lock();
        let line = tools[0][0]
            .description
            .lines()
            .find(|line| line.starts_with("- Builtins:"))
            .unwrap();
        assert!(line.contains("`wake`, `ask`"));
        assert_eq!(
            line,
            builtins.get_or_insert_with(|| line.to_owned()).as_str()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rendered_command_word_reaches_the_model_through_the_broker_leg() {
    let directory = temporary();
    let page = "Usage: probe <COMMAND>\n\nThis person's own lines.\n";
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![probe_listing(), rendered(page, "", 0)],
    )
    .await;
    let models = ModelScript::new([script_call("probe --help"), answer("done")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);

    run_session(
        runner,
        route(model_config()),
        message("show me the help"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["done"]);
    assert!(matches!(
        observed
            .recv()
            .await
            .expect("authorization request")
            .request,
        BrokerRequest::Capabilities { .. }
    ));
    let BrokerRequest::Run { word, argv, .. } =
        observed.recv().await.expect("the typed help").request
    else {
        panic!("a typed help is a run request");
    };
    assert_eq!(
        (word.as_str(), argv),
        (
            "probe",
            vec![dekopon_broker_protocol::Arg::Text("--help".to_owned())]
        )
    );
    assert_eq!(tool_message(&models, 1), format!("{page}[exit code: 0]"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_routes_script_deadline_is_what_the_shell_runs_under() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([script_call("while true; do :; done"), answer("done")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = crate::routes::BoundRoute {
        script_timeout: Duration::from_millis(1),
        ..route(model_config())
    };

    run_session(
        runner,
        route,
        message("loop forever"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["done"]);
    let tool = tool_message(&models, 1);
    assert!(
        tool.contains("dekopon-shell: script exceeded its 1ms deadline"),
        "the route's number is the one the script ended on: {tool}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_final_turn_decline_after_an_unanswered_call_warns_against_blind_retry() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![probe_listing(), ResponseEnvelope::error("internal", "lost")],
    )
    .await;
    let models = ModelScript::new([script_call("probe upper --text maybe"), decline_reply()]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let mut route = persistent_route(model_config(), window());
    route.limits.max_steps = 2;

    run_session(
        runner,
        route,
        owned_slack_message("maybe do this", true),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), [UNREPORTED_WORK_REPLY]);
    assert!(matches!(
        observed
            .recv()
            .await
            .expect("authorization request")
            .request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    let run = observed.recv().await.expect("the command run").request;
    assert!(
        matches!(
            &run,
            BrokerRequest::Run { word, argv, .. }
                if word == "probe" && argv == &["upper", "--text", "maybe"].map(|text| dekopon_broker_protocol::Arg::Text(text.to_owned()))
        ),
        "{run:?}"
    );
    assert!(
        observed.try_recv().is_err(),
        "the warning is not a delivered model answer and must not be durably recorded"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_step_stop_that_ends_in_a_decline_after_work_is_told_to_the_next_turn() {
    let work = || script_call("probe upper --text maybe");
    for (last_step, runs, line) in [
        (work(), 2, crate::session::MAX_STEPS_REPLY),
        (decline_reply(), 1, UNREPORTED_WORK_REPLY),
    ] {
        let directory = temporary();
        let run = || ResponseEnvelope::error("internal", "lost");
        let responses = std::iter::once(probe_listing())
            .chain(std::iter::repeat_with(run).take(runs))
            .chain([probe_listing()])
            .collect();
        let (broker, _observed) = stub_broker(directory.path(), responses).await;
        let models = ModelScript::new([work(), last_step, decline_reply(), answer("carried on")]);
        let driver = Arc::new(RecordingDriver::default());
        let runner = runner(broker, Arc::clone(&models), 4);
        let mut route = persistent_route(model_config(), window());
        route.limits.max_steps = 2;
        for text in ["maybe do this", "carry on"] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                owned_slack_message(text, true),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(driver.replies(), [line, "carried on"]);
        let asked = models.prompt(3).last().unwrap().1.clone();
        assert!(
            asked.contains(
                "[gateway: the previous turn stopped before answering: it reached its step limit."
            ),
            "{asked}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_untagged_line_ends_in_silence_after_finished_calls_but_reports_unknown_outcomes() {
    const REPORT: &str = "Here is what happened.";
    let read = || invoked("cli-probe.upper", json!({}));
    let write = || invoked("cli-probe.store", json!({}));
    let ended = |outcome| {
        let result = record_result(outcome, Some("no"));
        ResponseEnvelope::invocation(result, Vec::new(), Vec::new(), Vec::new())
    };
    let (once, twice) = ("probe one", "probe one; probe two");
    for (case, script, max_steps, runs, silent) in [
        (
            "a participant lookup",
            "probe lookup u8other",
            4,
            vec![invoked("cli-probe.lookup", json!({"user": "u8other"}))],
            true,
        ),
        ("a read before the last reply", once, 1, vec![read()], true),
        (
            "a denied read",
            once,
            4,
            vec![read(), ended(InvocationOutcome::Denied)],
            true,
        ),
        (
            "a failed read",
            once,
            4,
            vec![read(), ended(InvocationOutcome::Failed)],
            true,
        ),
        ("a write", once, 4, vec![write()], true),
        (
            "a denied write",
            once,
            4,
            vec![write(), ended(InvocationOutcome::Denied)],
            true,
        ),
        (
            "a read, then a write",
            twice,
            4,
            vec![read(), write()],
            true,
        ),
        (
            "a write, then a read",
            twice,
            4,
            vec![write(), read()],
            true,
        ),
        (
            "a capability the session never listed",
            once,
            4,
            vec![invoked("cli-probe.unlisted", json!({}))],
            true,
        ),
        (
            "an unknown outcome followed by a finished call",
            twice,
            4,
            vec![ResponseEnvelope::error("internal", "lost"), read()],
            false,
        ),
        (
            "a call whose outcome is unknown",
            once,
            4,
            vec![ResponseEnvelope::error("internal", "lost")],
            false,
        ),
    ] {
        let directory = temporary();
        let listing = probe_listing_of(vec![
            capability("cli-probe.lookup"),
            capability("cli-probe.upper"),
            capability("cli-probe.store"),
        ]);
        let calls = script.matches("probe").count();
        let responses = std::iter::once(listing).chain(runs).collect();
        let (broker, mut observed) = stub_broker(directory.path(), responses).await;
        let models = ModelScript::new([script_call(script), decline_reply(), answer(REPORT)]);
        let driver = Arc::new(RecordingDriver::default());
        let mut route = persistent_route(model_config(), window());
        route.limits.max_steps = max_steps;
        run_session(
            runner(broker, Arc::clone(&models), 4),
            route,
            owned_slack_message("<@u8other> which release?", true),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let ran = std::iter::from_fn(|| observed.try_recv().ok())
            .filter(|request| matches!(request.request, BrokerRequest::Run { .. }))
            .count();
        assert_eq!(ran, calls, "{case}");
        let (replies, requests): (&[&str], _) = if silent { (&[], 2) } else { (&[REPORT], 3) };
        assert_eq!(driver.replies(), replies, "{case}");
        assert_eq!(models.requests(), requests, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unclear_thread_post_needs_a_report_even_after_a_successful_lookup() {
    const REPORT: &str = "I couldn't confirm the update.";
    const UNCLEAR: &str = "Slack delivery unclear (response). Do not retry this post.";
    const SERVICE: &str = "Slack delivery unclear (service). Do not retry this post.";
    let wrong = || json!({"ok":true,"channel":"wrong","ts":"1700000000.000003"});
    let confirmed = || json!({"ok":true,"channel":"c0123abc","ts":"1700000000.000003"});
    for (steps, lookup, response, diagnostic, exit, expected) in [
        (4, false, wrong(), UNCLEAR, 1, Some(REPORT)),
        (2, false, wrong(), UNCLEAR, 1, Some(UNREPORTED_WORK_REPLY)),
        (4, true, wrong(), UNCLEAR, 0, Some(REPORT)),
        (4, false, confirmed(), "Slack confirmed the post", 0, None),
        (
            4,
            false,
            json!({"ok":false,"error":"ratelimited"}),
            SERVICE,
            1,
            None,
        ),
        (
            4,
            false,
            json!({"ok":false,"error":"internal_error"}),
            SERVICE,
            1,
            Some(REPORT),
        ),
        (
            4,
            false,
            json!({"ok":false,"error":"channel_not_found"}),
            "Slack refused the post (channel_not_found)",
            1,
            None,
        ),
    ] {
        let directory = temporary();
        let listing = ResponseEnvelope::capabilities(
            vec![
                capability("chat.slack.message.post"),
                capability("chat.slack.message.permalink"),
            ],
            vec!["chat".into()],
            BTreeMap::new(),
        );
        let mut responses = vec![listing, super::reply_attachments::post_proposal("update")];
        let mut script = "chat slack message post update".to_owned();
        if lookup {
            script.push_str("; chat slack message permalink 1700000000.000001");
            responses.push(invoked(
                "chat.slack.message.permalink",
                json!({"ts":"1700000000.000001"}),
            ));
        }
        let (broker, _) = stub_broker(directory.path(), responses).await;
        let last = if steps == 2 {
            decline_reply()
        } else {
            answer(REPORT)
        };
        let models = ModelScript::new([script_call(&script), decline_reply(), last]);
        let http = spawn_http_mock(move |path, body| {
            if path.starts_with("/api/chat.getPermalink") {
                return json!({"ok":true,"permalink":"https://example.invalid/thread"});
            }
            if serde_json::from_str::<Value>(body).unwrap()["text"] == "update" {
                return response.clone();
            }
            json!({"ok":true,"channel":"c0123abc","ts":"1700000000.000004"})
        });
        let mut route = persistent_route(model_config(), window());
        route.limits.max_steps = steps;
        let mut inbound = owned_slack_message("Any news?", true);
        inbound.mentions_only_others = lookup;
        run_session(
            runner(broker, Arc::clone(&models), 4),
            route,
            inbound,
            slack(&http.base).driver(),
        )
        .await;

        let receipt = tool_message(&models, 1);
        assert!(receipt.contains(diagnostic), "{receipt}");
        if lookup {
            assert!(
                receipt.contains("https://example.invalid/thread"),
                "{receipt}"
            );
        }
        assert!(
            receipt.ends_with(&format!("[exit code: {exit}]")),
            "{receipt}"
        );
        assert_eq!(
            models.requests(),
            if expected.is_some() { 3 } else { 2 },
            "{script}, {steps} steps"
        );
        let posts = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .map(|(_, body)| {
                let post: Value = serde_json::from_str(&body).unwrap();
                assert_eq!(post["channel"], "c0123abc");
                assert_eq!(post["thread_ts"], "1700000000.000001");
                post["text"].clone()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            posts,
            std::iter::once("update")
                .chain(expected)
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bound_route_opens_only_selected_skills_and_keeps_their_files_readable() {
    let directory = temporary();
    let skills = directory.path().join("skills");
    mounted_skill(&skills, "counting");
    fs::create_dir(skills.join("adding")).unwrap();
    fs::write(
        skills.join("adding/SKILL.md"),
        "---\nname: adding\ndescription: Adds numbers.\n---\nCheck the sum.",
    )
    .unwrap();
    let text = format!(
        "{}  skills: [skills/counting, skills/adding]\n  openSkills: [counting]\n",
        catalog_text(true, Some("reasoning"))
    );
    let catalog = LocalCatalog::from_str(directory.path().join("dekopon.yaml"), &text).unwrap();
    let resolved = resolved(directory.path(), &document(directory.path())).await;
    let routes = RoutingTable::bind(&resolved, &catalog).unwrap();
    let request = message("count the posts");
    let route = routes.route(&request).unwrap();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([
        read_skill("counting"),
        tool_call(
            "table",
            SKILL_TOOL_NAME,
            json!({"name": "counting", "resource": "references/table.md"}),
        ),
        read_skill("adding"),
        answer("Done."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route.clone(),
        request,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["Done."]);
    assert_eq!(models.requests(), 4);
    let system = |index| {
        models
            .prompt(index)
            .into_iter()
            .filter_map(|(role, text)| (role == "system").then_some(text))
            .collect::<Vec<_>>()
    };
    let first = system(0);
    let listing = first
        .iter()
        .find(|text| text.starts_with("Skills."))
        .unwrap();
    assert_eq!(
        listing,
        "Skills. When a request matches one, follow it. If its text isn't below, call `read_skill` with its name before you start.\n\n\
         - adding: Adds numbers.\n- counting: Counts things carefully.\n\n\
         # Skill: counting\nCounts things carefully.\n\n# Counting\n\nAlways count twice.\n\n\
         Resource files (read one with read_skill, giving this skill's name and the path): references/table.md"
    );
    assert!(!first.iter().any(|text| text.contains("Check the sum.")));
    for index in 1..models.requests() {
        assert_eq!(system(index), first);
    }
    assert_eq!(
        tool_message(&models, 1),
        "This skill is already open. Read its text above in the system message."
    );
    assert_eq!(
        tool_message(&models, 2),
        "# counting/references/table.md\n\none two three\n"
    );
    assert!(tool_message(&models, 3).contains("Check the sum."));
    assert_skill_tool(&models, &["adding", "counting"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_lists_mounted_skills_by_summary_and_reads_one_on_demand() {
    let directory = temporary();
    let skill = mounted_skill(directory.path(), "counting");
    let other = mounted_skill(directory.path(), "adding");
    let (broker, _observed) = stub_broker(
        directory.path(),
        inspection_responses(InvocationOutcome::Succeeded),
    )
    .await;
    let models = ModelScript::new([
        read_skill("missing"),
        read_skill("counting"),
        inspect_agent_config(),
        answer("Counted twice."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let route = crate::routes::BoundRoute {
        skills: Arc::from([skill, other]),
        ..route(model_config())
    };

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route,
        message("count the posts"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec!["Counted twice.".to_owned()]);
    assert_eq!(models.requests(), 4);
    let tools = models.tool_names(0);
    assert!(tools.contains(&SKILL_TOOL_NAME.to_owned()), "{tools:?}");
    assert!(
        tools.contains(&IMPROVEMENT_TOOL_NAME.to_owned()),
        "suggestions are offered on every session: {tools:?}"
    );
    let listing = models
        .prompt(0)
        .into_iter()
        .filter(|(role, _)| role == "system")
        .map(|(_, content)| content)
        .find(|content| content.contains("- counting: Counts things carefully."))
        .expect("the skills listing is a system message");
    assert_eq!(
        listing,
        "Skills. When a request matches one, call `read_skill` with its name before you start, and follow it.\n\n\
         - adding: Counts things carefully.\n- counting: Counts things carefully."
    );
    assert_skill_tool(&models, &["adding", "counting"]);
    assert_eq!(
        tool_message(&models, 1),
        "No skill by that name is mounted for this agent. Mounted skills: counting, adding."
    );
    let body = tool_message(&models, 2);
    assert!(body.contains("Always count twice."), "{body}");

    let view: Value =
        serde_json::from_str(&tool_message(&models, 3)).expect("the meta result is JSON");
    assert_eq!(view["skills"][0]["name"], "adding");
    assert_eq!(view["skills"][1]["name"], "counting");
    assert_eq!(view["skills"][1]["description"], "Counts things carefully.");
    assert_eq!(
        view["skills"][1]["resources"],
        json!(["references/table.md"])
    );
    assert!(!view.to_string().contains("Always count twice."));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_with_no_assets_keeps_the_fetch_tool_on_every_turn_and_refuses_the_call() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: "fetch-call".into(),
                kind: "function".to_owned(),
                function: ModelFunctionCall {
                    name: "fetch_chat_asset".to_owned(),
                    arguments: json!({"id": 1}).to_string(),
                },
            }],
            None,
        ),
        answer("There is nothing to look at."),
    ]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("look at my photo"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(models.requests(), 2);
    assert!(
        models
            .tool_names(0)
            .contains(&"fetch_chat_asset".to_owned())
    );
    assert_eq!(models.tool_names(0), models.tool_names(1));
    assert_eq!(
        tool_message(&models, 1),
        "There is no chat-asset:1 in this conversation. The reference lines in the messages above name the ones there are."
    );
    assert!(
        !models
            .prompts
            .lock()
            .iter()
            .flatten()
            .filter_map(ModelMessage::parts)
            .flatten()
            .any(|part| !matches!(part, dekopon_model::model::ContentPart::Text(_)))
    );
    assert_eq!(driver.replies(), ["There is nothing to look at."]);
}
