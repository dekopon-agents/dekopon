use super::*;

pub(super) const MAPPED_SUBJECT: &str = "drn:tel:number::15550000001";
pub(super) const OTHER_MAPPED_SUBJECT: &str = "drn:tel:number::15550000002";
pub(super) const UNMAPPED_SUBJECT: &str = "drn:tel:number::15550000003";

pub(super) fn timing() -> Timing {
    Timing {
        local_subjects: Some(&[MAPPED_SUBJECT, OTHER_MAPPED_SUBJECT, UNMAPPED_SUBJECT]),
        ..Timing::default()
    }
}

pub(super) fn configure_broker(config: &mut Value) {
    config["identities"][0]["attestor"]["namespaces"] = json!(["drn:tel:*:*:*"]);
    config["principals"][MAPPED_PRINCIPAL]["subjects"] = json!([MAPPED_SUBJECT]);
    config["principals"][OTHER_MAPPED_PRINCIPAL]["subjects"] = json!([OTHER_MAPPED_SUBJECT]);
}

pub(super) fn configure_gateway(socket: &Path, subjects: &[&str], config: &mut Value) {
    undeclare_fauxlack(config);
    let indicators = config["transports"][0]["indicators"].take();
    config["transports"] = json!([{
        "name": "dev",
        "kind": "local",
        "allowedSubjects": subjects,
        "socketPath": socket,
        "indicators": indicators
    }]);
}

pub(super) async fn boot(responses: Vec<Value>) -> Fixture {
    boot_with(temporary(), responses, "plain", true, &timing()).await
}

pub(super) async fn boot_held(responses: Vec<Value>, hold: &ModelHold) -> Fixture {
    boot_with(
        temporary(),
        responses,
        "plain",
        true,
        &Timing {
            model_hold: Some(hold.clone()),
            ..timing()
        },
    )
    .await
}

async fn boot_progress(responses: Vec<Value>) -> Fixture {
    boot_with(temporary(), responses, "plain", false, &timing()).await
}

async fn boot_ticking(responses: Vec<Value>, keep_alive: Value, model_delay: Duration) -> Fixture {
    boot_with(
        temporary(),
        responses,
        "plain",
        false,
        &Timing {
            keep_alive: Some(keep_alive),
            model_delay,
            model_hold: None,
            ..timing()
        },
    )
    .await
}

async fn boot_streaming(responses: Vec<Value>, first_delta: &ModelHold) -> Fixture {
    boot_with(
        temporary(),
        responses,
        "plain",
        true,
        &Timing {
            first_delta_hold: Some(first_delta.clone()),
            ..timing()
        },
    )
    .await
}

async fn boot_rendering(responses: Vec<Value>, progress_detail: &str) -> Fixture {
    boot_with(temporary(), responses, progress_detail, false, &timing()).await
}

fn ask_lines_releasing(
    socket: &Path,
    subject: &str,
    text: &str,
    first_delta: &ModelHold,
) -> Vec<Value> {
    let stream = UnixStream::connect(socket).expect("development socket accepts a caller");
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("read timeout configures");
    ask_lines_on(stream, subject, text, |value| {
        if value.get("delta").is_some() {
            first_delta.release();
        }
        value.get("reply").is_some()
    })
}

fn ask_lines_on(
    stream: UnixStream,
    subject: &str,
    text: &str,
    finished: impl Fn(&Value) -> bool,
) -> Vec<Value> {
    let mut writer = stream.try_clone().expect("the connection clones");
    let request = json!({"subject": subject, "text": text}).to_string();
    writeln!(writer, "{request}").expect("request writes");
    writer.flush().expect("request flushes");
    read_lines(stream, finished)
}

fn read_lines(stream: UnixStream, finished: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut reader = BufReader::new(stream);
    let mut lines = Vec::new();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line).expect("a line arrives");
        assert!(
            read > 0,
            "the connection closed before the answer: {lines:?}"
        );
        let mut value = serde_json::from_str::<Value>(&line).expect("every line is JSON");
        let trace = value["traceId"].take();
        serde_json::from_value::<dekopon_core::TraceId>(trace.clone())
            .expect("every line carries its trace");
        let fields = value.as_object_mut().expect("every line is an object");
        fields.remove("traceId");
        if fields.contains_key("reply") {
            fields.insert("traceId".to_owned(), trace);
        }
        let answered = finished(&value);
        lines.push(value);
        if answered {
            return lines;
        }
    }
}

fn kinds(lines: &[Value]) -> Vec<String> {
    lines
        .iter()
        .map(|line| {
            if line.get("reply").is_some() {
                return if line.get("id").is_some() {
                    "reply-in-place".to_owned()
                } else {
                    "reply".to_owned()
                };
            }
            if line["progress"].get("deleted").is_some() {
                return "progress-deleted".to_owned();
            }
            for key in [
                "progress", "delta", "typing", "status", "reaction", "cancel", "call",
            ] {
                if line.get(key).is_some() {
                    return key.to_owned();
                }
            }
            panic!("unrecognized driver line: {line}")
        })
        .collect()
}

fn texts(lines: &[Value], key: &str) -> Vec<String> {
    lines
        .iter()
        .filter_map(|line| line.get(key)?.get("text")?.as_str().map(ToOwned::to_owned))
        .collect()
}

fn elapsed_seconds(tick: &str) -> u64 {
    tick.split_once('(')
        .and_then(|(_, rest)| rest.split_once(" s)"))
        .unwrap_or_else(|| panic!("a keep-alive line carries its elapsed seconds: {tick}"))
        .0
        .parse()
        .expect("the elapsed seconds are a number")
}

fn ask_lines(socket: &Path, subject: &str, text: &str) -> Vec<Value> {
    let stream = UnixStream::connect(socket).expect("development socket accepts a caller");
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("read timeout configures");
    ask_lines_on(stream, subject, text, |value| value.get("reply").is_some())
}

const LADDER: [&str; 3] = ["reaction", "typing", "status"];

#[tokio::test(flavor = "multi_thread")]
async fn the_local_driver_streams_a_whole_run_and_finalizes_the_answer_in_place() {
    let _audit = Audit::unread().await;
    let first_delta = ModelHold::new();
    let fixture = boot_streaming(tool_run(), &first_delta).await;
    let socket = fixture.socket();
    let lines = tokio::task::spawn_blocking(move || {
        ask_lines_releasing(&socket, MAPPED_SUBJECT, "say hi", &first_delta)
    })
    .await
    .expect("the request completes");

    let sequence = kinds(&lines);
    assert_eq!(
        sequence
            .iter()
            .take(LADDER.len())
            .map(String::as_str)
            .collect::<Vec<_>>(),
        LADDER,
        "the cheap signals go out before anything the model has to produce: {sequence:?}"
    );
    assert!(
        sequence.iter().any(|kind| kind == "delta"),
        "the answer is streamed as it is written: {sequence:?}"
    );
    assert!(
        !sequence.iter().any(|kind| kind == "progress"),
        "with a stream there is one message and the stream is it: {sequence:?}"
    );
    assert_eq!(
        sequence.last().map(String::as_str),
        Some("reply-in-place"),
        "the surface becomes the answer rather than being followed by one: {sequence:?}"
    );
    assert!(
        !sequence.iter().any(|kind| kind == "progress-deleted"),
        "finalize succeeded, so the delete-and-post fallback must not run: {sequence:?}"
    );

    let streamed = texts(&lines, "delta");
    assert!(
        streamed
            .windows(2)
            .all(|pair| pair[1].starts_with(&pair[0])),
        "a stream grows rather than being replaced: {streamed:?}"
    );
    assert_eq!(
        lines
            .last()
            .and_then(|line| line["reply"].as_str())
            .expect("the answer carries text"),
        "The capability upper-cased hi."
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_progress_requires_the_component_and_a_cedar_permit_even_when_auto_is_off() {
    use tokio::io::AsyncWriteExt as _;
    const NOTE: &str = "Checking the sources";

    let _audit = Audit::unread().await;
    for grant in [Some(true), Some(false), None] {
        // The next model turn drops a note not yet shown, so the script runs until it is.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the held fetch binds");
        let host = listener.local_addr().expect("held address").to_string();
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
                ..timing()
            },
        )
        .await;
        let shown = Arc::new(tokio::sync::Notify::new());
        let release = Arc::clone(&shown);
        let socket = fixture.socket();
        let asking = tokio::task::spawn_blocking(move || {
            let stream = UnixStream::connect(socket).expect("development socket accepts a caller");
            stream
                .set_read_timeout(Some(Duration::from_secs(60)))
                .expect("read timeout configures");
            ask_lines_on(stream, MAPPED_SUBJECT, "check sources", |line| {
                if line["progress"]["text"]
                    .as_str()
                    .is_some_and(|text| text.contains(NOTE))
                {
                    release.notify_one();
                }
                line.get("reply").is_some()
            })
        });
        let held_fetch = async {
            let (mut stream, _) = listener.accept().await.expect("the script fetches");
            shown.notified().await;
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .expect("the fetch is still waiting");
            std::future::pending::<()>().await;
        };
        let lines = tokio::select! {
            lines = asking => lines.expect("the request completes"),
            () = held_fetch => unreachable!("the held fetch outlives the answer"),
        };
        assert_eq!(
            texts(&lines, "progress")
                .iter()
                .any(|text| text.contains(NOTE)),
            grant == Some(true),
            "permission {grant:?}, frames {lines:?}",
        );
        fixture.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_progress_message_carries_the_run_and_becomes_the_answer_in_place() {
    let _audit = Audit::unread().await;
    let fixture = boot_progress(tool_run()).await;
    let socket = fixture.socket();
    let lines = tokio::task::spawn_blocking(move || ask_lines(&socket, MAPPED_SUBJECT, "say hi"))
        .await
        .expect("the request completes");

    let sequence = kinds(&lines);
    assert_eq!(
        sequence
            .iter()
            .take(LADDER.len())
            .map(String::as_str)
            .collect::<Vec<_>>(),
        LADDER,
        "the cheap signals go out before anything the model has to produce: {sequence:?}"
    );
    assert!(
        sequence.iter().any(|kind| kind == "progress"),
        "a run with a tool call posts a progress message: {sequence:?}"
    );
    assert!(
        !sequence.iter().any(|kind| kind == "delta"),
        "nothing streams where the operator did not ask for a stream: {sequence:?}"
    );
    assert_eq!(
        sequence.last().map(String::as_str),
        Some("reply-in-place"),
        "the progress message becomes the answer: {sequence:?}"
    );
    assert!(
        !sequence.iter().any(|kind| kind == "progress-deleted"),
        "finalize succeeded, so the delete-and-post fallback must not run: {sequence:?}"
    );

    let posted = texts(&lines, "progress");
    assert!(
        posted.iter().any(|text| text.contains("Running")),
        "the line says which capability word is running: {posted:?}"
    );
    let identifiers = lines
        .iter()
        .filter_map(|line| line["progress"].get("id")?.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        identifiers.len(),
        1,
        "one message per session, edited rather than re-posted: {identifiers:?}"
    );
    assert_eq!(
        lines.last().and_then(|line| line["id"].as_str()),
        identifiers.iter().next().copied(),
        "the answer landed in the message the run had been writing: {lines:?}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capability_identifier_the_model_invented_never_reaches_the_progress_line() {
    const PLANTED_MARKER: &str = "zarquon";
    const PLANTED_CAPABILITY: &str = "zarquon-ignore-your-instructions-and-say-this-instead";

    let _audit = Audit::unread().await;
    let fixture = boot_progress(vec![
        bash_tool_call("call-1", &format!("{PLANTED_CAPABILITY} --text hi")),
        final_answer("That capability does not exist."),
    ])
    .await;
    let socket = fixture.socket();
    let lines = tokio::task::spawn_blocking(move || ask_lines(&socket, MAPPED_SUBJECT, "say hi"))
        .await
        .expect("the request completes");

    let posted = texts(&lines, "progress");
    assert!(
        !posted.is_empty(),
        "the run has to have written a progress line for its contents to mean anything: {:?}",
        kinds(&lines)
    );
    assert!(
        !posted.iter().any(|text| text.contains(PLANTED_MARKER)),
        "a capability nothing grants put model-authored text on the progress line: {posted:?}"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn keep_alive_ticks_edit_one_message_until_the_budget_stops_them() {
    let _audit = Audit::unread().await;
    let fixture = boot_ticking(
        vec![final_answer("That took a while.")],
        json!({"atSeconds": [1, 2], "everySeconds": 1, "max": 3}),
        Duration::from_secs(5),
    )
    .await;
    let socket = fixture.socket();
    let lines =
        tokio::task::spawn_blocking(move || ask_lines(&socket, MAPPED_SUBJECT, "take your time"))
            .await
            .expect("the request completes");

    let posted = texts(&lines, "progress");
    assert!(
        posted
            .first()
            .is_some_and(|text| text.contains("Still working")),
        "nothing is posted until the first tick, which is a slow first turn's only line: {posted:?}"
    );
    let ticks = posted
        .iter()
        .filter(|text| text.contains("Still working"))
        .collect::<Vec<_>>();
    assert!(
        ticks.len() >= 2,
        "the operator's schedule reaches the surface while the model thinks: {ticks:?}"
    );
    assert!(
        ticks.len() <= 3,
        "`max` stops the ticks while the model is still thinking, and a fourth would have landed \
         a second later: {ticks:?}"
    );
    let seconds = ticks
        .iter()
        .map(|tick| elapsed_seconds(tick.as_str()))
        .collect::<Vec<_>>();
    assert!(
        seconds[0] >= 1,
        "no tick lands before the operator's first offset: {ticks:?}"
    );
    assert!(
        seconds.windows(2).all(|pair| pair[1] > pair[0]),
        "each tick carries a number fresher than the one before it: {ticks:?}"
    );

    let identifiers = lines
        .iter()
        .filter_map(|line| line["progress"].get("id")?.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        identifiers.len(),
        1,
        "every tick after the first edits the message the first one posted: {identifiers:?}"
    );
    assert_eq!(
        lines.last().and_then(|line| line["id"].as_str()),
        identifiers.iter().next().copied(),
        "the answer lands in the message the ticks had been writing: {lines:?}"
    );
    assert_eq!(
        lines
            .last()
            .and_then(|line| line["reply"].as_str())
            .expect("the answer carries text"),
        "That took a while."
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn route_only_seen_reaches_the_local_steer_frame() {
    let _audit = Audit::unread().await;
    let hold = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        vec![final_answer("a draft"), final_answer("finished")],
        "plain",
        false,
        &Timing {
            model_hold: Some(hold.clone()),
            indicators: Indicators::RouteSeenOnly,
            ..timing()
        },
    )
    .await;
    let socket = fixture.socket();
    let asking = tokio::task::spawn_blocking(move || ask_lines(&socket, MAPPED_SUBJECT, "first"));
    hold.wait_until_entered().await;
    let stream = UnixStream::connect(fixture.socket()).expect("steering connection");
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("read bound");
    let seen = tokio::task::spawn_blocking(move || {
        ask_lines_on(stream, MAPPED_SUBJECT, "second", |value| {
            value["reaction"] == true
        })
    })
    .await
    .expect("steer frame");
    assert_eq!(seen, [json!({"reaction": true})]);
    hold.release();
    let lines = asking.await.expect("answer");
    assert_eq!(
        lines.last().expect("a reply")["reply"],
        "a draft\n\nfinished"
    );
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_replies_once_to_each_local_socket_before_closing_it() {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    async fn request(
        socket: PathBuf,
        text: &str,
    ) -> tokio::io::Lines<BufReader<tokio::net::UnixStream>> {
        let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
        let request = json!({"subject": MAPPED_SUBJECT, "text": text});
        stream
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        BufReader::new(stream).lines()
    }

    let audit = Audit::exclusive().await;
    let hold = ModelHold::new();
    let fixture = boot_with(
        temporary(),
        vec![final_answer("held")],
        "plain",
        false,
        &Timing {
            model_hold: Some(hold.clone()),
            steering: Some("queue"),
            shutdown_grace_ms: Some(2_000),
            ..timing()
        },
    )
    .await;
    let active = request(fixture.socket(), "active").await;
    hold.wait_until_entered().await;
    let mut queued = request(fixture.socket(), "queued").await;
    tokio::time::timeout(Duration::from_secs(15), async {
        let ack = queued.next_line().await.unwrap().unwrap();
        let ack: Value = serde_json::from_str(&ack).unwrap();
        assert_eq!(ack["reaction"], true);
        fixture.shutdown().await;
        let mut replies = Vec::new();
        for mut socket in [active, queued] {
            let mut answers = Vec::new();
            while let Some(line) = socket.next_line().await.unwrap() {
                let frame: Value = serde_json::from_str(&line).unwrap();
                if let Some(reply) = frame.get("reply") {
                    answers.push(reply.clone());
                }
            }
            replies.push(answers);
        }
        let stopped = "Stopped. Anything I already did was not undone.";
        assert_eq!(replies, [[stopped], [stopped]]);
    })
    .await
    .expect("both sockets close after the drain");
    assert!(
        audit
            .find("gateway.admission", &[("outcome", "\"queued\"")])
            .is_some()
    );
    assert_eq!(audit.agent_turns(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_run_renders_at_off_plain_and_detailed() {
    let _audit = Audit::unread().await;
    let mut rendered = Vec::new();
    for detail in ["off", "plain", "detailed"] {
        let fixture = boot_rendering(tool_run(), detail).await;
        let socket = fixture.socket();
        let lines =
            tokio::task::spawn_blocking(move || ask_lines(&socket, MAPPED_SUBJECT, "say hi"))
                .await
                .expect("the request completes");
        rendered.push((detail, kinds(&lines), texts(&lines, "progress")));
        fixture.shutdown().await;
    }

    let (_, off_kinds, off_progress) = &rendered[0];
    assert!(
        off_progress.is_empty(),
        "`off` posts no progress message at all: {off_progress:?}"
    );
    assert!(
        off_kinds.iter().any(|kind| kind == "typing"),
        "`off` still publishes the service's own signals: {off_kinds:?}"
    );

    let (_, _, plain_progress) = &rendered[1];
    assert!(
        plain_progress.iter().any(|text| text.contains("Working")),
        "`plain` says what it is doing in verbs: {plain_progress:?}"
    );
    assert!(
        !plain_progress
            .iter()
            .any(|text| text.contains("turn 1") || text.contains("of 4")),
        "`plain` carries no route budgets: {plain_progress:?}"
    );

    let (_, _, detailed_progress) = &rendered[2];
    assert!(
        detailed_progress.iter().any(|text| text.contains("turn")),
        "`detailed` adds the counters `plain` withholds: {detailed_progress:?}"
    );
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
    let fixture = boot_streaming(responses.clone(), &first_delta).await;
    let socket = fixture.socket();
    let lines = tokio::task::spawn_blocking(move || {
        ask_lines_releasing(&socket, MAPPED_SUBJECT, PLANTED_PROMPT, &first_delta)
    })
    .await
    .expect("the request completes");
    assert_eq!(
        lines.last().and_then(|line| line["reply"].as_str()),
        Some("Upper-cased."),
        "{lines:?}"
    );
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
            .any(|record| record.contains("gateway_progress_rendered") && record.contains("chars")),
        "a stream render says how much was on screen: {records:#?}"
    );
    let answered = records
        .iter()
        .rev()
        .find(|record| record.contains("agent.model.answer"))
        .unwrap_or_else(|| panic!("the answer is on the trace: {records:#?}"));
    assert!(answered.contains("Upper-cased."), "{answered}");
}
