use super::*;
use crate::store::millis;
use dekopon_agent::wake::{CancelledWake, WakeRefusal};
use opentelemetry::logs::AnyValue;
use opentelemetry_sdk::logs::{LogBatch, LogExporter, SdkLogRecord, SdkLoggerProvider};

const NOTE: &str = "private-note-125";
const SCRIPT: &str = "echo private-command-621";
const OUTPUT: &str = "private-output-927";
const SECOND: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Default)]
pub(super) struct Logs(Arc<Mutex<Vec<SdkLogRecord>>>);

impl LogExporter for Logs {
    async fn export(&self, batch: LogBatch<'_>) -> opentelemetry_sdk::error::OTelSdkResult {
        for (record, _) in batch.iter() {
            if record.event_name() == Some("gateway.wake.lifecycle") {
                self.0.lock().push(record.clone());
            }
        }
        Ok(())
    }
}

pub(super) fn capture() -> Option<(dekopon_telemetry::TelemetryGuard, Logs, SpanSink)> {
    const CHILD: &str = "DEKOPON_TEST_WAKE_SUBSCRIBER";
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return None;
    }
    let (provider, spans) = exporting_provider();
    let logs = Logs::default();
    let guard = dekopon_telemetry::Install::new(dekopon_telemetry::Console {
        format: dekopon_telemetry::ConsoleFormat::Json,
        writer: dekopon_telemetry::ConsoleWriter::Stderr,
        filter: dekopon_telemetry::ConsoleFilter::Directive("off".into()),
    })
    .with_traces(provider, "wake-test", crate::OTEL_TRACE_FILTER)
    .with_logs(
        SdkLoggerProvider::builder()
            .with_simple_exporter(logs.clone())
            .build(),
        crate::OTEL_LOG_FILTER,
    )
    .install()
    .unwrap();
    Some((guard, logs, spans))
}

pub(super) fn field<'a>(log: &'a SdkLogRecord, name: &str) -> Option<&'a AnyValue> {
    log.attributes_iter()
        .find(|(key, _)| key.as_str() == name)
        .map(|(_, value)| value)
}

impl Logs {
    pub(super) fn history(
        &self,
        kind: &str,
        expected: &[(&str, Option<&str>)],
    ) -> Vec<SdkLogRecord> {
        let records = std::mem::take(&mut *self.0.lock());
        assert_eq!(records.len(), expected.len(), "{records:?}");
        let scheduled = field(&records[0], "wake.schedule.trace_id").unwrap();
        for (record, &(operation, reason)) in records.iter().zip(expected) {
            assert_eq!(field(record, "transport"), Some(&"dev".into()));
            assert_eq!(field(record, "conversation.id"), Some(&"dev".into()));
            assert_eq!(field(record, "agent"), Some(&"reviewer".into()));
            assert_eq!(field(record, "wake.kind"), Some(&kind.to_owned().into()));
            assert_eq!(field(record, "wake.id"), Some(&"1".into()));
            assert_eq!(field(record, "wake.schedule.trace_id"), Some(scheduled));
            assert_eq!(
                field(record, "wake.operation"),
                Some(&operation.to_owned().into())
            );
            assert_eq!(
                field(record, "reason"),
                reason.map(|r| AnyValue::from(r.to_owned())).as_ref()
            );
            for private in [NOTE, SCRIPT, OUTPUT] {
                assert!(!format!("{record:?}").contains(private));
            }
        }
        records
    }
}

fn schedule(directory: &Path, now: SystemTime) {
    let acquired = acquire(&directory.join("state").join("state.sqlite"));
    let (store, _) = restored(&acquired, now);
    tracing::info_span!("schedule").in_scope(|| {
        assert_eq!(once(&store, anchor(), NOTE, now), WakeId(1));
    });
}

#[tokio::test]
async fn the_due_time_and_receiving_turn_survive_reload_and_number_reuse() {
    let Some((guard, logs, spans)) = capture() else {
        return;
    };
    let now = Room::past();
    let mut directory = temporary();
    let broker = broker_back(directory.path(), vec![]);
    let models = ModelScript::new([answer("first"), answer("second")]);
    let mut histories = Vec::new();
    for reply in ["first", "second"] {
        schedule(directory.path(), now);
        let (room, gateway) =
            agent_change::with_settings(directory, broker.clone(), &models, true).await;
        let serving = Serving::serve(gateway, std::future::pending());
        room.posted_once_and_settled(&[reply]).await;
        serving.stop().await;
        assert!(wakes::stored_wakes(&room.store).is_empty());
        directory = room.into_directory();
        histories.push(logs.history(
            "once",
            &[
                ("created", None),
                ("triggered", Some("due")),
                ("started", None),
            ],
        ));
    }
    guard.shutdown().unwrap();
    let spans = spans.0.lock();
    let mut seen = BTreeSet::new();
    for steps in histories {
        for step in &steps {
            assert_eq!(
                field(step, "wake.due_unix_ms"),
                Some(&AnyValue::Int(millis(now + SECOND) as i64))
            );
        }
        let source = steps[0].trace_context().unwrap();
        assert!(seen.insert(source.trace_id.to_string()));
        assert_eq!(
            field(&steps[0], "wake.schedule.trace_id"),
            Some(&source.trace_id.to_string().into())
        );
        let received = steps[2].trace_context().unwrap();
        let turn = spans
            .iter()
            .find(|s| s.name == "gateway.turn" && s.span_context.span_id() == received.span_id)
            .unwrap();
        assert_eq!(turn.span_context.trace_id(), received.trace_id);
        assert!(spans.iter().any(|s| {
            s.name == "transport.receive"
                && s.span_context.trace_id() == received.trace_id
                && s.links.iter().any(|link| {
                    link.span_context.trace_id() == source.trace_id
                        && link.span_context.span_id() == source.span_id
                })
        }));
    }
}

#[tokio::test]
async fn cancellation_wins_before_dispatch_and_failed_registration_is_silent() {
    let Some((guard, logs, _)) = capture() else {
        return;
    };
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = Room::past();
    let id = once(&store, anchor(), NOTE, now);
    let delivery = due(&store, now + SECOND).pop().unwrap();
    assert_eq!(
        store.cancel_for(&anchor(), None, id),
        Ok(CancelledWake::BeforeItsTurn)
    );
    assert!(!delivery.fired.into_inbound().message_id.starts_its_turn());
    store.durable_for_test().unwrap().deny_writes_for_test(true);
    assert!(matches!(
        store.register(anchor(), NOTE.into(), now, Schedule::Once { after: SECOND }),
        Err(WakeRefusal::Store)
    ));
    guard.shutdown().unwrap();
    logs.history(
        "once",
        &[
            ("created", None),
            ("triggered", Some("due")),
            ("cancelled", Some("before-turn")),
        ],
    );
}

#[tokio::test]
async fn cancellation_reports_when_the_turn_already_started() {
    let Some((guard, logs, _)) = capture() else {
        return;
    };
    let directory = temporary();
    let store = wakes::wake_store(directory.path());
    let now = Room::past();
    let id = once(&store, anchor(), NOTE, now);
    let delivery = due(&store, now + SECOND).pop().unwrap();
    let message = delivery.fired.into_inbound();
    assert!(message.message_id.starts_its_turn());
    assert_eq!(
        store.cancel_for(&anchor(), None, id),
        Ok(CancelledWake::DuringAPersonsTurn)
    );
    delivery
        .ticket
        .settle(DeliveryDisposition::Handled)
        .unwrap();
    guard.shutdown().unwrap();
    logs.history(
        "once",
        &[
            ("created", None),
            ("triggered", Some("due")),
            ("started", None),
            ("cancelled", Some("during-turn")),
        ],
    );
}

#[tokio::test]
async fn a_refusal_and_an_unread_reminder_end_with_their_own_reasons() {
    let Some((guard, logs, _)) = capture() else {
        return;
    };
    for (disposition, reason) in [
        (DeliveryDisposition::Refused, "refused"),
        (DeliveryDisposition::Unread, "unread"),
    ] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        let now = Room::past();
        once(&store, anchor(), NOTE, now);
        let delivery = due(&store, now + SECOND).pop().unwrap();
        delivery.ticket.settle(disposition).unwrap();
        assert!(wakes::stored_wakes(&store).is_empty());
        logs.history(
            "once",
            &[
                ("created", None),
                ("triggered", Some("due")),
                ("ended", Some(reason)),
            ],
        );
    }
    guard.shutdown().unwrap();
}

#[tokio::test]
async fn an_orphan_ends_without_a_receiving_turn() {
    let Some((guard, logs, spans)) = capture() else {
        return;
    };
    let directory = temporary();
    let broker = broker_back(directory.path(), vec![]);
    let mut room = Room::new(
        directory,
        broker,
        Arc::new(ModelScript::forbidden()),
        (1, 1),
    );
    let mut route = room.document["routes"]["/slack/dev"].take();
    route["id"] = json!("u8xyz");
    room.document["routes"] = json!({"/slack/dev/dm/other": route});
    once(&room.store, anchor(), NOTE, Room::past());
    let serving = room.serve().await;
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    serving.stop().await;
    guard.shutdown().unwrap();
    logs.history(
        "once",
        &[
            ("created", None),
            ("triggered", Some("due")),
            ("ended", Some("orphaned")),
        ],
    );
    assert!(!spans.0.lock().iter().any(|s| s.name == "gateway.turn"));
    assert!(room.chat.posted().is_empty());
}

#[tokio::test]
async fn a_disabled_agent_has_one_late_start_at_the_original_due_time() {
    let Some((guard, logs, _)) = capture() else {
        return;
    };
    let directory = temporary();
    let now = Room::past();
    schedule(directory.path(), now);
    let models = ModelScript::new([answer("back")]);
    let broker = broker_back(directory.path(), vec![]);
    let (room, mut gateway) = agent_change::with_settings(directory, broker, &models, false).await;
    assert!(room.store.next_at().is_none());
    agent_change::set_enabled(&room, true);
    gateway.reconcile().await;
    let serving = Serving::serve(gateway, std::future::pending());
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    serving.stop().await;
    assert_eq!(models.requests(), 1);
    assert_eq!(room.chat.posted().len(), 1);
    guard.shutdown().unwrap();
    let records = logs.history(
        "once",
        &[
            ("created", None),
            ("waiting", Some("agent-disabled")),
            ("triggered", Some("due")),
            ("started", None),
        ],
    );
    assert_eq!(
        field(&records[3], "wake.late"),
        Some(&AnyValue::Boolean(true))
    );
    for record in records {
        assert_eq!(
            field(&record, "wake.due_unix_ms"),
            Some(&AnyValue::Int(millis(now + SECOND) as i64))
        );
    }
}

fn check(store: &WakeStore, verdict: Verdict, delay: Duration) -> Option<Delivery> {
    let now = store.next_at().unwrap();
    let tick = store.take_due(now).unwrap().ticks.pop().unwrap();
    match tick.resolve(store, verdict, now + delay).unwrap() {
        Resolved::Rearmed => None,
        Resolved::Fired(delivery) => Some(*delivery),
        Resolved::Gone => panic!("check lost"),
    }
}

fn assert_due(records: &[SdkLogRecord], due: SystemTime) {
    for record in records {
        assert_eq!(
            field(record, "wake.due_unix_ms"),
            Some(&AnyValue::Int(millis(due) as i64))
        );
    }
}

fn quiet() -> Verdict {
    Verdict::Wait {
        output: OUTPUT.into(),
    }
}

fn found() -> Verdict {
    Verdict::Fire {
        output: OUTPUT.into(),
    }
}

fn failed() -> Verdict {
    Verdict::Failed {
        exit: dekopon_process::ExitCode::DENIED,
        output: OUTPUT.into(),
    }
}

fn start(delivery: Delivery) -> InboundMessage {
    let message = delivery.fired.into_inbound();
    assert!(message.message_id.starts_its_turn());
    delivery
        .ticket
        .settle(DeliveryDisposition::Handled)
        .unwrap();
    message
}

#[tokio::test]
async fn repeat_checks_only_report_new_findings_and_first_failures() {
    let Some((guard, logs, _)) = capture() else {
        return;
    };
    let directory = temporary();
    let now = SystemTime::UNIX_EPOCH + 1_700_000_000 * SECOND;
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _) = restored(&acquired, now);
    store
        .register(
            anchor(),
            NOTE.into(),
            now,
            Schedule::Repeat {
                every_seconds: 30.try_into().unwrap(),
                first: Some(SECOND),
                probe: Some(Probe::scripted_for_test(SCRIPT)),
            },
        )
        .unwrap();
    assert!(check(&store, quiet(), Duration::ZERO).is_none());
    let finding = store.next_at().unwrap();
    let completed = finding + 7 * SECOND;
    check(&store, found(), 7 * SECOND).unwrap().ticket.park();
    drop(store);
    let (store, mut replay) = restored(&acquired, now);
    let delivery = replay.wakes.pop().unwrap();
    delivery
        .ticket
        .settle(DeliveryDisposition::Rejected)
        .unwrap();
    let retry = store.next_at().unwrap();
    due(&store, retry)
        .pop()
        .unwrap()
        .ticket
        .settle(DeliveryDisposition::OverBudget {
            until: retry + SECOND,
            line: crate::wake::WaitLine::Said,
        })
        .unwrap();
    let delivery = due(&store, retry + SECOND).pop().unwrap();
    let elapsed = || {
        SystemTime::now()
            .duration_since(completed)
            .unwrap()
            .as_secs()
    };
    let before = elapsed();
    let message = start(delivery);
    let after = elapsed();
    assert_eq!(
        message.message_id.room_id().as_deref(),
        Some("1700000038.000000-wake-1")
    );
    let due_at = humantime::format_rfc3339_seconds(completed);
    assert!((before..=after).any(|seconds| {
        let late = humantime::format_duration(Duration::from_secs(seconds));
        message.text.starts_with(&format!(
            "[gateway: this was due at {due_at} and starts {late} late."
        ))
    }));
    assert!(check(&store, found(), SECOND).is_none());
    let failure = store.next_at().unwrap();
    start(check(&store, failed(), 5 * SECOND).unwrap());
    assert!(check(&store, failed(), SECOND).is_none());
    guard.shutdown().unwrap();
    let records = logs.history(
        "repeat",
        &[
            ("created", None),
            ("triggered", Some("match")),
            ("started", None),
            ("triggered", Some("check-failed")),
            ("started", None),
        ],
    );
    assert_due(&records[..1], now + SECOND);
    assert_due(&records[1..3], finding);
    assert_due(&records[3..], failure);
}

#[tokio::test]
async fn watches_distinguish_matches_failures_and_both_deadline_paths() {
    let Some((guard, logs, _)) = capture() else {
        return;
    };
    let now = SystemTime::UNIX_EPOCH + 1_700_000_000 * SECOND;
    for (every, until, verdict, delay, reason, expected) in [
        (2, 4, Some(quiet()), 120, "deadline", 4),
        (3, 4, None, 0, "deadline", 4),
        (1, 4, Some(quiet()), 3, "deadline", 4),
        (2, 6, Some(found()), 5, "match", 4),
        (3, 8, Some(failed()), 5, "check-failed", 6),
    ] {
        let directory = temporary();
        let store = wakes::wake_store(directory.path());
        store
            .register(
                anchor(),
                NOTE.into(),
                now,
                Schedule::Watch {
                    every: every * SECOND,
                    until: until * SECOND,
                    probe: Probe::scripted_for_test(SCRIPT).posting(true),
                },
            )
            .unwrap();
        assert!(check(&store, quiet(), Duration::ZERO).is_none());
        let delivery = match verdict {
            Some(verdict) => check(&store, verdict, delay * SECOND).unwrap(),
            None => due(&store, now + until * SECOND).pop().unwrap(),
        };
        start(delivery);
        let records = logs.history(
            "watch",
            &[
                ("created", None),
                ("triggered", Some(reason)),
                ("started", None),
            ],
        );
        assert_due(&records[..1], now + every * SECOND);
        assert_due(&records[1..], now + expected * SECOND);
    }
    guard.shutdown().unwrap();
}
