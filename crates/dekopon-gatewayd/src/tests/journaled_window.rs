use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_journaled_window_survives_a_restart_of_the_gateway() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("Two things broke."),
        answer("The second one was the database."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let route = persistent_route(model_config(), window());

    for text in ["what broke?", "and the second one?"] {
        let restarted = journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
            journal.path(),
        );
        run_session(
            restarted,
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    assert_eq!(
        models.prompt(1),
        transcript(&[
            ("system", &expected_instructions()),
            ("system", JOURNAL_FIDELITY_NOTICE),
            ("user", "[gateway: unmapped participant]\nwhat broke?"),
            ("assistant", "Two things broke."),
            (
                "user",
                "[gateway: unmapped participant]\nand the second one?"
            ),
        ]),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn photos_from_an_idle_expired_window_stay_with_their_message() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Nice photos."), answer("Here they are again.")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = journaled_runner(
        broker,
        Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
        journal.path(),
    );
    let route = persistent_route(
        model_config(),
        MemoryWindow {
            idle_timeout: Duration::from_millis(1),
            ..window()
        },
    );
    let mut photos = message("four photos");
    photos.assets = (0..4)
        .map(|index| pending(&format!("photo-{index}.png"), "image/png", 12))
        .collect();

    run_session(
        Arc::clone(&runner),
        route.clone(),
        photos,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    run_session(
        Arc::clone(&runner),
        route,
        message("do another thing with those four images"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    let prompt = models.prompt(1);
    let (_, latest) = prompt.last().expect("a user message");
    for index in 0..4 {
        assert!(
            prompt[2]
                .1
                .contains(&format!("photo-{index}.png (image/png"))
                && !latest.contains(&format!("photo-{index}.png")),
            "{prompt:?}"
        );
    }
    assert_eq!(prompt[2], ("user".to_owned(), prompt[2].1.clone()));
    assert!(prompt[2].1.starts_with("[gateway: unmapped participant]"));
    assert!(prompt[2].1.contains("four photos"));
}
