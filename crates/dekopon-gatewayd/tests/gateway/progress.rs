use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn explicit_progress_requires_the_component_and_a_cedar_permit_even_when_auto_is_off() {
    use tokio::io::AsyncWriteExt as _;
    const NOTE: &str = "Checking the sources";
    for grant in [Some(true), Some(false), None] {
        let audit = Audit::exclusive().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = listener.local_addr().unwrap().to_string();
        let script =
            format!("chat-progress '{NOTE}' --eta 30 && httpprobe fetch --uri http://{host}/");
        let fixture = boot_with(
            temporary(),
            vec![bash_tool_call("note", &script), final_answer("Done.")],
            "off",
            false,
            &Timing {
                grant_progress: grant,
                fetch_host: Some(host),
                ..Timing::default()
            },
        )
        .await;
        let socket = fixture.socket();
        let asking = tokio::task::spawn_blocking(move || ask(&socket, "check sources"));
        if grant == Some(true) {
            let (mut stream, _) = tokio::time::timeout(Duration::from_secs(30), listener.accept())
                .await
                .unwrap()
                .unwrap();
            assert!(
                audit
                    .wait_for_gateway_event("gateway_progress_rendered")
                    .await
            );
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        }
        assert_eq!(asking.await.unwrap(), "Done.");
        fixture.shutdown().await;
        let notes: Vec<_> = audit
            .progress_records()
            .into_iter()
            .filter(|(record, _)| has(record, "kind", "\"note\""))
            .collect();
        assert_eq!(
            notes.len(),
            usize::from(grant == Some(true)),
            "{grant:?} {notes:?}"
        );
        if let Some((note, _)) = notes.first() {
            assert!(
                note.contains(NOTE) && has(note, "note.eta_s", "30"),
                "{note}"
            );
        }
        let rendered = audit.records().into_iter().any(|record| {
            has(&record, "event", "\"gateway_progress_rendered\"")
                && has(&record, "primitive", "\"progress\"")
                && has(&record, "outcome", "\"ok\"")
        });
        assert_eq!(rendered, grant == Some(true), "{grant:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_trace_carries_one_progress_record_per_event_and_no_prompt_script_or_result_text() {
    const PLANTED_PROMPT: &str = "zarquon-the-planted-question";
    const PLANTED_RESULT: &str = "zarquon-the-planted-result";

    let audit = Audit::exclusive().await;
    let script = format!("probe upper --text {PLANTED_RESULT} | jq -r .text");
    let responses = vec![
        bash_tool_call("call-1", &script),
        final_answer("Upper-cased."),
    ];
    let first_delta = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        responses.clone(),
        "plain",
        false,
        &Timing {
            first_delta_hold: Some(first_delta.clone()),
            ..Timing::default()
        },
    )
    .await;
    let socket = fixture.socket();
    let asking =
        tokio::task::spawn_blocking(move || post(&socket, "alice", "dalice", None, PLANTED_PROMPT));
    first_delta.wait_until_entered().await;
    assert!(
        audit
            .wait_for_gateway_event("gateway_progress_rendered")
            .await
    );
    first_delta.release();
    let lines = asking.await.unwrap();
    assert_eq!(answer(&lines), "Upper-cased.");
    fixture.shutdown().await;

    let progress = audit.progress_records();
    let kinds = progress
        .iter()
        .map(|(record, _)| field(record, "kind").unwrap_or("no-kind"))
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            "started",
            "model_turn",
            "answered",
            "tool_started",
            "tool_finished",
            "model_turn",
            "answered",
            "finished",
            "terminal_answered",
        ],
        "the run's events, one record each: {progress:#?}"
    );
    for (record, scope) in &progress {
        assert!(
            scope.contains(&"gateway.session"),
            "a progress record outside the session's trace: {record} under {scope:?}"
        );
    }
    let planted_upper = PLANTED_RESULT.to_uppercase();
    for planted in [
        PLANTED_PROMPT,
        script.as_str(),
        PLANTED_RESULT,
        planted_upper.as_str(),
    ] {
        assert!(
            !progress.iter().any(|(record, _)| record.contains(planted)),
            "a progress record carried {planted}: {progress:#?}"
        );
        assert!(
            !lines
                .iter()
                .filter(|line| line["call"].is_null() || planted != PLANTED_RESULT)
                .any(|line| line.to_string().contains(planted)),
            "a rendered line carried {planted}: {lines:?}"
        );
    }

    let records = audit.records();
    let (terminal, _) = progress.last().expect("the run ended");
    assert!(
        has(
            terminal,
            "stream.deltas",
            &scripted_deltas(&responses).to_string()
        ),
        "the count is the scripted one: {terminal}"
    );
    assert!(
        records
            .iter()
            .any(|record| record.contains("gateway_progress_rendered")
                && has(record, "primitive", "\"finalize\"")
                && has(record, "outcome", "\"ok\"")),
        "the progress message became the answer: {records:#?}"
    );
    let answered = records
        .iter()
        .rev()
        .find(|record| record.contains("agent.model.answer"))
        .unwrap_or_else(|| panic!("the answer is on the trace: {records:#?}"));
    assert!(answered.contains("Upper-cased."), "{answered}");
}
