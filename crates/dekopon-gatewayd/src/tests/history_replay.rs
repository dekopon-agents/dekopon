use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn missing_replayed_suggestion_receipts_do_not_imply_the_calls_did_not_run() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        suggest_improvement(),
        suggest_improvement(),
        answer("I sent two suggestions."),
        answer("Two suggestions."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());

    for text in ["send two suggestions", "did you send them?"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    for index in [1, 2] {
        assert_eq!(
            tool_message(&models, index),
            "Recorded suggestion for the operator. Continue with the task, or finish."
        );
    }
    assert_eq!(
        models.prompt(3),
        transcript(&[
            ("system", &expected_instructions()),
            (
                "user",
                "[gateway: unmapped participant]\nsend two suggestions"
            ),
            ("assistant", "I sent two suggestions."),
            ("system", FIDELITY_NOTICE),
            (
                "user",
                "[gateway: unmapped participant]\ndid you send them?"
            ),
        ]),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_persistent_route_replays_the_previous_exchange_into_the_next_prompt() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("Two things broke."),
        answer("The second one was the database."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());

    for text in ["what broke?", "and the second one?"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(
        driver.replies(),
        vec![
            "Two things broke.".to_owned(),
            "The second one was the database.".to_owned()
        ]
    );
    assert_eq!(
        models.prompt(0),
        transcript(&[
            ("system", &expected_instructions()),
            ("user", "[gateway: unmapped participant]\nwhat broke?")
        ]),
        "the first message of a conversation starts clean"
    );
    assert_eq!(
        models.prompt(1),
        transcript(&[
            ("system", &expected_instructions()),
            ("user", "[gateway: unmapped participant]\nwhat broke?"),
            ("assistant", "Two things broke."),
            ("system", FIDELITY_NOTICE),
            (
                "user",
                "[gateway: unmapped participant]\nand the second one?"
            ),
        ]),
        "instructions first, then what the conversation remembers, then the new message"
    );
    assert_eq!(capability_listings(&mut observed), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_system_text_is_the_agents_instructions_and_the_chats_notes_and_never_its_limits() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(5, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("untimed"),
        answer("timed"),
        answer("blank"),
        answer("local"),
        answer("whatsapp"),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let timed = timed_route(model_config(), Duration::from_secs(300));
    let blank = crate::routes::BoundRoute {
        instructions: Some("\n".to_owned()),
        ..timed.clone()
    };
    let silent = crate::routes::BoundRoute {
        instructions: None,
        ..timed.clone()
    };
    let mut whatsapp = message("hello");
    whatsapp.reply = ReplyTarget::WhatsApp {
        recipient: "16034700182".to_owned(),
    };

    for (route, inbound) in [
        (route(model_config()), message("hello")),
        (timed, message("hello")),
        (blank, message("hello")),
        (silent.clone(), message("hello")),
        (silent, whatsapp),
    ] {
        run_session(
            Arc::clone(&runner),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    let hello = ("user", "[gateway: unmapped participant]\nhello");
    for index in [0, 1] {
        assert_eq!(
            models.prompt(index),
            transcript(&[("system", "Answer briefly."), hello])
        );
    }
    for index in [2, 3] {
        assert_eq!(models.prompt(index), transcript(&[hello]));
    }
    assert_eq!(
        models.prompt(4),
        transcript(&[
            ("system", crate::session::RESTRICTED_REPLY_ASSETS_NOTE),
            hello
        ])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_shot_route_starts_from_an_empty_prompt_every_message() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Two things broke."), answer("Which one?")]);
    let driver = Arc::new(RecordingDriver::default());
    let journal = temporary();
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());

    for text in ["what broke?", "and the second one?"] {
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(
        models.prompt(1),
        transcript(&[
            ("system", &expected_instructions()),
            (
                "user",
                "[gateway: unmapped participant]\nand the second one?"
            )
        ]),
        "a oneShot route carries attribution without replaying prior exchanges"
    );
    assert_eq!(
        runner.conversations.tracked(),
        0,
        "a oneShot route stores nothing at all"
    );
    assert!(fs::read_dir(journal.path()).unwrap().next().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_narrowed_grant_drops_the_history_it_was_built_under() {
    // Narrowing a subject's grant must also drop history fetched under the wider one, or revoked
    // output would keep being replayed from the window.
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper"), capability("gh.pr_view")],
                Vec::new(),
                BTreeMap::new(),
            ),
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
        ],
    )
    .await;
    let models = ModelScript::new([
        answer("Pull request 12 is open."),
        answer("I can't see it."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());
    let mut first = message("what is in pr 12?");
    first.assets = vec![pending("wider-grant.png", "image/png", 10)];

    for inbound in [first, message("and now?")] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(
        models.prompt(1),
        transcript(&[
            ("system", &expected_instructions()),
            ("user", "[gateway: unmapped participant]\nand now?")
        ]),
        "a changed grant set starts with neither the old transcript nor attachment metadata"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn history_records_a_file_by_its_arrival_line_and_only_the_current_prompt_carries_the_inventory()
 {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("A screenshot."), answer("Still one file.")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());
    let mut first = message("what is this?");
    first.assets = vec![pending("shot.png", "image/png", 10)];

    for inbound in [first, message("and now?")] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    let first_prompt = models.prompt(0);
    assert!(
        first_prompt[1].1.contains("files in this conversation"),
        "{first_prompt:?}"
    );
    let second = models.prompt(1);
    assert_eq!(
        second[1],
        (
            "user".to_owned(),
            "[gateway: unmapped participant]\nwhat is this?\n[gateway: attached chat-asset:1 — shot.png]".to_owned()
        ),
        "the recorded turn keeps the arrival and drops the inventory note"
    );
    assert_eq!(
        second[2],
        ("assistant".to_owned(), "A screenshot.".to_owned())
    );
    assert!(second[4].1.starts_with(
        "[gateway: unmapped participant]\nand now?\n\n[gateway: files in this conversation"
    ));
    assert!(second[4].1.contains("shot.png"), "{second:?}");
    assert!(
        !second[4].1.contains("attached to this message"),
        "{second:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_grant_removes_the_conversation_rather_than_only_refusing_the_message() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
            ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new()),
        ],
    )
    .await;
    let models = ModelScript::new([answer("Here is the secret plan.")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());

    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("what is the plan?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(runner.conversations.tracked(), 1);

    run_session(
        Arc::clone(&runner),
        route,
        message("remind me"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(
        driver.replies().last().map(String::as_str),
        Some(UNAUTHORIZED_REPLY)
    );
    assert_eq!(
        models.requests(),
        1,
        "a revoked subject costs no model call"
    );
    assert_eq!(
        runner.conversations.tracked(),
        0,
        "a revoked subject must not leave their exchange resident"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_session_records_the_question_it_could_not_answer() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::scripted([None, Some(answer("It was the database."))]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());

    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("what broke?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), vec![FAILURE_REPLY.to_owned()]);

    run_session(
        Arc::clone(&runner),
        route,
        message("try again"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(
        models.prompt(1),
        transcript(&[
            ("system", &expected_instructions()),
            ("user", "[gateway: unmapped participant]\nwhat broke?"),
            ("system", FIDELITY_NOTICE),
            (
                "user",
                "[gateway: unmapped participant]\n[gateway: the previous turn stopped before answering: the model call failed (protocol). Capability calls already made were not undone.]\ntry again"
            ),
        ]),
        "an unanswered turn replays the question and nothing in the answer's place"
    );
    let replies = driver.replies();
    assert!(
        !replies
            .iter()
            .any(|reply| reply.contains(FAILURE_REPLY) && reply != FAILURE_REPLY),
        "{replies:?}"
    );
}
