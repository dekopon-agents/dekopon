use super::*;

const LIMIT: u64 = 1_000_000;

async fn boot_budgeted(directory: tempfile::TempDir) -> Fixture {
    boot_with(
        directory,
        vec![final_answer("Answered.")],
        "plain",
        true,
        &Timing {
            token_budget: Some(LIMIT),
            ..Timing::default()
        },
    )
    .await
}

async fn asked(fixture: &Fixture) -> String {
    let socket = fixture.socket();
    tokio::task::spawn_blocking(move || ask(&socket, MAPPED_SUBJECT, "what broke?"))
        .await
        .expect("the request completes")
}

fn store(directory: &tempfile::TempDir) -> rusqlite::Connection {
    rusqlite::Connection::open(directory.path().join("state.sqlite")).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_gateway_refuses_by_what_its_budget_had_already_spent() {
    let _audit = Audit::exclusive().await;
    let fixture = boot_budgeted(temporary()).await;
    assert_eq!(asked(&fixture).await, "Answered.");
    let mut directory = fixture.shutdown().await;
    let settled: (String, String, i64) = store(&directory)
        .query_row(
            "SELECT agent, model, tokens FROM budgeted_calls",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(settled, (AGENT.to_owned(), "mock".to_owned(), 15));

    let died_open = "INSERT INTO budgeted_calls (agent, model, admitted_ms, estimate)
        SELECT agent, model, settled_ms, 999900 FROM budgeted_calls";
    store(&directory).execute(died_open, []).unwrap();
    for _ in 0..2 {
        let fixture = boot_budgeted(directory).await;
        let reply = asked(&fixture).await;
        assert!(
            reply.starts_with(
                "I'm at 99% of my token budget (5-hour rolling window): 85 tokens left and this message needs about "
            ),
            "{reply}"
        );
        assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
        directory = fixture.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_budget_row_that_cannot_be_written_stops_the_gateway_before_its_call_is_sent() {
    let _audit = Audit::exclusive().await;
    let directory = boot_budgeted(temporary()).await.shutdown().await;
    store(&directory)
        .execute_batch(
            "CREATE TRIGGER deny BEFORE INSERT ON budgeted_calls
             BEGIN SELECT RAISE(ABORT, 'denied'); END",
        )
        .unwrap();
    let fixture = boot_budgeted(directory).await;
    let reply = asked(&fixture).await;
    assert!(
        reply.starts_with("Stopped: something broke on my side"),
        "{reply}"
    );
    let stopped = fixture.gateway.await.expect("the gateway task exits");
    assert!(
        matches!(stopped, Err(dekopon_gatewayd::GatewaydError::Store(_))),
        "{stopped:?}"
    );
    assert_eq!(fixture.model_requests.load(Ordering::SeqCst), 0);
    fixture.stop_broker.send(()).unwrap();
    fixture.broker.await.unwrap().unwrap();
}
