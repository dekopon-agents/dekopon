pub(crate) mod assets;

use super::super::journal::records::tests::{fixture, journal};
use super::*;
use crate::{
    config::ModelConfig,
    routes::RoutingTable,
    session::{ModelFactory, SessionError, SharedModel},
};
use dekopon_agent::memory_tools::Rung;
use dekopon_model::model::{AssistantTurn, ChatModel, ModelTool};
use dekopon_model_token_governor::ModelUsage;
use parking_lot::Mutex;
use std::{collections::VecDeque, sync::atomic::AtomicUsize, time::Duration};

async fn run(resources: Arc<Resources>, queued: Queued, cancel: watch::Receiver<bool>) -> Next {
    let span = summarize_span(&queued.task, &queued.since);
    let owner = Arc::clone(&resources.thread_owner);
    let next = super::run(resources, queued, cancel, span).await;
    owner.drain().await;
    next
}

const STEM: &str = "reviewer/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

enum Action {
    Text(&'static str),
    TextWithUsage(&'static str, ModelUsage),
    Timeout,
    Cancelled,
    Refused,
    Failed,
    Panic,
    Hold(Arc<Gate>),
}
struct Script {
    callers: Mutex<Vec<dekopon_broker_protocol::Attestation>>,
    actions: Mutex<VecDeque<Action>>,
    calls: AtomicUsize,
    inputs: Mutex<Vec<String>>,
    parts: Mutex<Vec<SeenPart>>,
}
#[derive(Debug, PartialEq)]
enum SeenPart {
    Image {
        mime: String,
        bytes: Vec<u8>,
    },
    File {
        name: String,
        mime: String,
        bytes: Vec<u8>,
    },
}
struct Gate {
    started: tokio::sync::Notify,
    released: Mutex<bool>,
    wake: parking_lot::Condvar,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: tokio::sync::Notify::new(),
            released: Mutex::new(false),
            wake: parking_lot::Condvar::new(),
        })
    }
    fn release(&self) {
        *self.released.lock() = true;
        self.wake.notify_all();
    }
}
impl ChatModel for Script {
    fn complete(
        &self,
        messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(dekopon_model::TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let mut captured = String::new();
        for message in messages {
            if let Some(parts) = message.parts() {
                for part in parts {
                    use dekopon_model::model::ContentPart;
                    match part {
                        ContentPart::Image { mime, data } => {
                            self.parts.lock().push(SeenPart::Image {
                                mime: mime.clone(),
                                bytes: data.read().unwrap(),
                            })
                        }
                        ContentPart::File { name, mime, data } => {
                            self.parts.lock().push(SeenPart::File {
                                name: name.clone(),
                                mime: mime.clone(),
                                bytes: data.read().unwrap(),
                            })
                        }
                        ContentPart::Text(_) | ContentPart::Audio { .. } => {}
                    }
                }
            }
            if let ModelMessage::Journal {
                message: ReplayMessage::User(texts),
            } = message
            {
                for text in texts {
                    match text {
                        Text::Owned(text) => captured.push_str(text),
                        Text::File { file, offset, len } => captured.push_str(
                            &super::super::journal::records::escaped_text(
                                file,
                                *offset,
                                *len,
                                256 * 1024,
                            )
                            .unwrap(),
                        ),
                        Text::Opaque(_) => panic!("opaque source in summary input"),
                    }
                }
            } else if let Some(text) = message.content() {
                captured.push_str(text);
            }
        }
        self.inputs.lock().push(captured);
        let action = self
            .actions
            .lock()
            .pop_front()
            .expect("one action per expected call");
        let text = match action {
            Action::Text(text) => text,
            Action::TextWithUsage(text, usage) => {
                return Ok(AssistantTurn::new(
                    Some(text.to_owned()),
                    Vec::new(),
                    Some(usage),
                ));
            }
            Action::Timeout => return Err(InferenceError::DeadlineExceeded),
            Action::Cancelled => return Err(InferenceError::Cancelled),
            Action::Refused => {
                return Err(InferenceError::Provider(
                    dekopon_model::error::ProviderFailure::new(403, "refused"),
                ));
            }
            Action::Failed => {
                return Err(InferenceError::Provider(
                    dekopon_model::error::ProviderFailure::new(500, "fake summary error"),
                ));
            }
            Action::Panic => panic!("fake summary panic"),
            Action::Hold(gate) => {
                gate.started.notify_one();
                let mut released = gate.released.lock();
                while !*released {
                    if gate
                        .wake
                        .wait_for(&mut released, Duration::from_secs(10))
                        .timed_out()
                    {
                        panic!("test did not release its held model");
                    }
                }
                "held"
            }
        };
        Ok(AssistantTurn::new(Some(text.to_owned()), Vec::new(), None))
    }
}
struct Factory(Arc<Script>);
impl ModelFactory for Factory {
    fn build_for(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: watch::Receiver<bool>,
        claim: Option<&dekopon_broker_protocol::Attestation>,
    ) -> Result<SharedModel, SessionError> {
        self.0.callers.lock().extend(claim.cloned());
        self.build_bound(model, runtime, cancel)
    }

    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::<Script>::clone(&self.0))
    }
}
fn resources(
    journal: Arc<Journal>,
    actions: impl IntoIterator<Item = Action>,
    configured: bool,
) -> (Resources, Arc<Script>) {
    let script = Arc::new(Script {
        callers: Mutex::default(),
        actions: Mutex::new(actions.into_iter().collect()),
        calls: AtomicUsize::new(0),
        inputs: Mutex::new(Vec::new()),
        parts: Mutex::new(Vec::new()),
    });
    let mut routes = RoutingTable::default();
    if configured {
        routes.mount_for_test("summary".to_owned(), Arc::new(serde_json::from_value(serde_json::json!({"kind":"openaiCompatible","name":"summary","endpoint":"http://127.0.0.1:9","model":"fixture","modalities":["image"],"timeoutMs":1000})).unwrap()));
    }
    (
        Resources {
            assets: Arc::new(AssetStore::new(16, Duration::from_secs(3600))),
            journal,
            current: CurrentGeneration::boot(Arc::new(routes), Arc::default()),
            models: Arc::new(ModelCache::new(Arc::new(Factory(Arc::clone(&script))))),
            counts: Arc::default(),
            thread_owner: crate::threads::Owner::new(16),
            shell_threads: dekopon_test_support::shell_threads(),
        },
        script,
    )
}
fn task() -> SlotTask {
    SlotTask {
        stem: STEM.to_owned(),
        record: fixture().id,
        turn: fixture().turn,
        part: NonZeroU8::new(1).unwrap(),
        subject: Subject::Record,
        access: None,
    }
}
fn slots(journal: &Journal) -> Vec<Slot> {
    journal
        .record_snapshot(STEM, true)
        .unwrap()
        .unwrap()
        .records
        .remove(0)
        .header
        .summaries
}
async fn wait_for(journal: &Journal, predicate: impl Fn(&[Slot]) -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if predicate(&slots(journal)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("summary state reached");
}
fn failed(slot: &Slot, kind: SummaryFailure) -> bool {
    matches!(slot, Slot::Error(error) if error.kind == kind)
}

pub(crate) fn assert_failed_summary(client: &dyn ChatModel, subject: Subject) {
    let plan = fixture().plan.unwrap();
    let call = Call {
        agent: "reviewer".parse().unwrap(),
        model: plan.model.clone(),
        backend: "openai-compatible",
        via: Via::Summary,
        effort: None,
    };
    let task = SlotTask { subject, ..task() };
    let result = match subject {
        Subject::Record => complete_summary(
            client,
            call,
            vec![Text::Owned("chat".into())],
            &[],
            task.part,
            plan.parts[0],
        ),
        Subject::Asset(_) => super::assets::complete(
            client,
            call,
            &task,
            SummaryInput::Binary {
                mime: "application/pdf".into(),
                blob: dekopon_model::asset::DiskBlob::from_bytes(b"%PDF-1.4").unwrap(),
            },
            &[],
            &plan,
        ),
    };
    assert!(matches!(result, Completed::Slot(slot) if failed(&slot, SummaryFailure::ModelFailed)));
}

#[tokio::test]
async fn a_summary_span_exports_the_reported_input_and_cached_counts() {
    use opentelemetry::{Value, trace::TracerProvider as _};
    use tracing_subscriber::prelude::*;

    let (provider, exported) = crate::tests::exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("summary-test")))
        .set_default();
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (resources, _) = resources(
        journal,
        [Action::TextWithUsage(
            "summary",
            ModelUsage {
                input_tokens: Some(120),
                cached_input_tokens: Some(90),
                ..ModelUsage::default()
            },
        )],
        true,
    );
    run(
        Arc::new(resources),
        Queued {
            task: task(),
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .await;
    provider.shutdown().unwrap();

    let spans = exported.0.lock();
    let summary = spans
        .iter()
        .find(|span| span.name == "memory.summarize")
        .expect("summary span exported");
    for (key, tokens) in [
        ("gen_ai.usage.input_tokens", 120),
        ("gen_ai.usage.cache_read.input_tokens", 90),
    ] {
        assert_eq!(
            summary
                .attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == key)
                .map(|attribute| &attribute.value),
            Some(&Value::I64(tokens)),
        );
    }
}

#[tokio::test]
async fn summary_errors_map_to_slot_failures() {
    for (empty, limit) in [("", 8), ("🦀", 1)] {
        let (_dir, journal) = journal();
        let mut record = fixture();
        record.plan.as_mut().unwrap().parts[1] = limit.try_into().unwrap();
        journal.append_record(STEM, &record, Vec::new()).unwrap();
        let (resources, script) = resources(
            Arc::clone(&journal),
            [Action::Timeout, Action::Text(empty), Action::Cancelled],
            true,
        );
        let resources = Arc::new(resources);
        let cancel = watch::channel(false).1;
        assert!(matches!(
            run(
                Arc::clone(&resources),
                Queued {
                    task: task(),
                    since: Instant::now()
                },
                cancel.clone()
            )
            .await,
            Next::Continue(_)
        ));
        let mut task = task();
        task.part = NonZeroU8::new(2).unwrap();
        assert!(matches!(
            run(
                Arc::clone(&resources),
                Queued {
                    task: task.clone(),
                    since: Instant::now()
                },
                cancel.clone()
            )
            .await,
            Next::Continue(_)
        ));
        task.part = NonZeroU8::new(3).unwrap();
        assert!(matches!(
            run(
                resources,
                Queued {
                    task,
                    since: Instant::now()
                },
                cancel
            )
            .await,
            Next::Stop
        ));
        let slots = slots(&journal);
        assert!(failed(&slots[0], SummaryFailure::Timeout));
        assert!(failed(&slots[1], SummaryFailure::Empty));
        assert_eq!(slots[2], Slot::Running);
        assert_eq!(script.calls.load(Ordering::Relaxed), 3);
        let boot = journal.load_summary_tasks(64.try_into().unwrap()).unwrap();
        assert_eq!(boot.requeued, 1);
        assert_eq!(boot.tasks.len(), 1);
        assert_eq!(boot.tasks[0].part.get(), 3);
    }
}

#[tokio::test]
async fn an_unconfigured_plan_model_stops_its_chain() {
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (resources, script) = resources(Arc::clone(&journal), [], false);
    let mut boot = journal.load_summary_tasks(64.try_into().unwrap()).unwrap();
    assert!(matches!(
        run(
            Arc::new(resources),
            Queued {
                task: boot.tasks.pop().unwrap(),
                since: Instant::now()
            },
            watch::channel(false).1
        )
        .await,
        Next::Stop
    ));
    assert!(
        slots(&journal)
            .iter()
            .all(|slot| failed(slot, SummaryFailure::Unconfigured))
    );
    assert_eq!(script.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn queued_summaries_still_run_after_their_model_gains_a_limit() {
    use crate::tests::{active_routes, catalog_root, document, resolved};
    let root = catalog_root();
    let mut doc = document(root.path());
    let model = doc["models"]
        .as_object_mut()
        .unwrap()
        .remove("local-qwen")
        .unwrap();
    doc["models"]["summary"] = model;
    doc["metering"]["models"] =
        serde_json::json!({"summary":{"meters":[{"kind":"fixed","period":"1d","limit":1000}]}});
    let config = resolved(root.path(), &doc).await;
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (resources, script) = resources(Arc::clone(&journal), [Action::Text("ok")], false);
    resources
        .current
        .replace_routes_for_test(Arc::new(active_routes(&config)));
    let mut boot = journal.load_summary_tasks(64.try_into().unwrap()).unwrap();
    assert!(matches!(
        run(
            Arc::new(resources),
            Queued {
                task: boot.tasks.pop().unwrap(),
                since: Instant::now()
            },
            watch::channel(false).1
        )
        .await,
        Next::Continue(_)
    ));
    assert_eq!(script.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_panicked_summary_marks_its_later_parts() {
    let (capture, _guard) = crate::tests::capture_spans();
    let (_dir, journal) = journal();
    let mut first = fixture();
    first.summaries = vec![Slot::Queued; 2];
    first.plan.as_mut().unwrap().parts.truncate(2);
    journal.append_record(STEM, &first, Vec::new()).unwrap();
    let mut second = fixture();
    second.id = RecordId(2.try_into().unwrap());
    second.summaries = vec![Slot::Queued];
    second.plan.as_mut().unwrap().parts.truncate(1);
    journal.append_record(STEM, &second, Vec::new()).unwrap();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [Action::Panic, Action::Text("next")],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    sender
        .enqueue(SlotTask {
            record: second.id,
            ..task()
        })
        .await;
    wait_for(&journal, |slots| {
        slots
            .iter()
            .all(|slot| failed(slot, SummaryFailure::Panicked))
    })
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
            if matches!(snapshot.records[1].header.summaries[0], Slot::Generated(_)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(script.calls.load(Ordering::Relaxed), 2);
    owned.shutdown().await;
    let panicked: Vec<_> = capture
        .records()
        .into_iter()
        .filter(|record| {
            record.field("message") == Some("gateway.memory.summary.transition")
                && record.field("memory.summary.failure") == Some("panicked")
        })
        .collect();
    assert_eq!(
        panicked
            .iter()
            .map(|record| record.field("memory.summary.part").unwrap())
            .collect::<Vec<_>>(),
        ["1", "2"]
    );
    assert!(
        panicked
            .iter()
            .all(|record| record.parent() == Some("memory.summarize"))
    );
}

#[tokio::test]
async fn a_record_renumbered_while_its_task_waits_in_a_full_queue_is_still_summarized() {
    let (_dir, journal) = journal();
    let (from, into) = ("reviewer/room-from", "reviewer/room-into");
    let row = |id: u64, ts: Option<&str>, slot: Slot| {
        let mut row = fixture();
        row.id = RecordId(std::num::NonZeroU64::new(id).unwrap());
        row.room_message = ts.map(|ts| crate::memory::record::RoomMessage {
            author: dekopon_core::Subject::slack_user("T1", "U1").unwrap(),
            message_id: ts.to_owned(),
            native_root: ts.to_owned(),
            others: Vec::new(),
        });
        row.plan.as_mut().unwrap().parts.truncate(1);
        row.summaries = vec![slot];
        row
    };
    journal
        .append_record(STEM, &row(1, None, Slot::Queued), Vec::new())
        .unwrap();
    journal
        .append_record(
            into,
            &row(1, Some("1700000000.000020"), Slot::Queued),
            Vec::new(),
        )
        .unwrap();
    journal
        .append_record(
            from,
            &row(
                1,
                Some("1700000000.000010"),
                Slot::Generated("c".to_owned()),
            ),
            Vec::new(),
        )
        .unwrap();
    let gate = Gate::new();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [Action::Hold(Arc::clone(&gate)), Action::Text("a")],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(resources, NonZeroUsize::MIN, NonZeroUsize::MIN, &mut owned);
    sender.enqueue(task()).await;
    gate.started.notified().await;
    sender
        .enqueue(SlotTask {
            stem: into.to_owned(),
            ..task()
        })
        .await;
    let mut overflowed = Vec::new();

    journal
        .adopt(from, into, |_| true, &mut |replacement| {
            sender.replace(replacement, &mut overflowed)
        })
        .unwrap();
    sender.overflow_all(overflowed);

    let summaries = |stem: &str| {
        journal
            .record_snapshot(stem, true)
            .unwrap()
            .unwrap()
            .records
            .iter()
            .map(|head| (head.header.id.0.get(), head.header.summaries[0].clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        summaries(into),
        [(1, Slot::Generated("c".to_owned())), (2, Slot::Queued)]
    );
    gate.release();
    tokio::time::timeout(Duration::from_secs(10), async {
        while summaries(into)[1].1 != Slot::Generated("a".to_owned()) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the renumbered record is summarized");
    assert_eq!(summaries(STEM), [(1, Slot::Generated("held".to_owned()))]);
    assert_eq!(script.calls.load(Ordering::Relaxed), 2);
    owned.shutdown().await;
}

fn room_row(
    id: u64,
    turn: u64,
    ts: &str,
    at_ms: u64,
    summaries: Vec<Slot>,
) -> super::super::record::TurnRecord {
    let mut row = fixture();
    row.id = RecordId(id.try_into().unwrap());
    row.turn = TurnId(turn);
    row.at_ms = at_ms;
    row.room_message = Some(crate::memory::record::RoomMessage {
        author: dekopon_core::Subject::slack_user("T1", "U1").unwrap(),
        message_id: ts.to_owned(),
        native_root: ts.to_owned(),
        others: Vec::new(),
    });
    row.plan.as_mut().unwrap().parts.truncate(summaries.len());
    row.summaries = summaries;
    row
}

fn summaries_in(journal: &Journal, stem: &str) -> Vec<(u64, Vec<Slot>)> {
    journal
        .record_snapshot(stem, true)
        .unwrap()
        .unwrap()
        .records
        .into_iter()
        .map(|head| (head.header.id.0.get(), head.header.summaries))
        .collect()
}

async fn wait_for_summaries(journal: &Journal, stem: &str, expected: &[(u64, Vec<Slot>)]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while summaries_in(journal, stem) != expected {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{:?}", summaries_in(journal, stem)));
}

fn one_part_held(journal: &Journal) {
    let mut held = fixture();
    held.summaries = vec![Slot::Queued];
    held.plan.as_mut().unwrap().parts.truncate(1);
    journal.append_record(STEM, &held, Vec::new()).unwrap();
}

const FROM: &str = "source/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER: &str = "agent/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const INTO: &str = "agent/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

#[tokio::test]
async fn a_rejection_deferred_by_an_adoption_never_fails_the_record_its_cap_cut_moves_into_its_id()
{
    let (dir, mut journal) = journal();
    one_part_held(&journal);
    for row in [
        room_row(1, 10, "1700000000.000010", 150, vec![Slot::Queued]),
        room_row(2, 30, "1700000000.000030", 50, vec![Slot::Queued]),
    ] {
        journal.append_record(FROM, &row, Vec::new()).unwrap();
    }
    let len = std::fs::read_dir(dir.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum::<u64>();
    Arc::get_mut(&mut journal)
        .unwrap()
        .agent_bytes
        .insert("agent".to_owned(), len * 3 / 4);
    let gate = Gate::new();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [Action::Hold(Arc::clone(&gate)), Action::Text("a")],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(resources, NonZeroUsize::MIN, NonZeroUsize::MIN, &mut owned);
    sender.enqueue(task()).await;
    gate.started.notified().await;
    let mut overflowed = Vec::new();

    journal
        .adopt(FROM, INTO, |_| true, &mut |replacement| {
            sender.replace(replacement, &mut overflowed)
        })
        .unwrap();
    assert!(overflowed.is_empty(), "{overflowed:?}");
    sender.overflow_all(overflowed);

    assert_eq!(summaries_in(&journal, INTO), [(2, vec![Slot::Queued])]);
    gate.release();
    wait_for_summaries(
        &journal,
        INTO,
        &[(2, vec![Slot::Generated("a".to_owned())])],
    )
    .await;
    assert_eq!(slots(&journal), [Slot::Generated("held".to_owned())]);
    assert_eq!(script.calls.load(Ordering::Relaxed), 2);
    owned.shutdown().await;
}

#[tokio::test]
async fn an_overflow_written_after_another_rewrite_moved_its_id_marks_nothing() {
    let (dir, mut journal) = journal();
    one_part_held(&journal);
    for row in [
        room_row(1, 10, "1700000000.000010", 150, vec![Slot::Queued]),
        room_row(2, 30, "1700000000.000030", 50, vec![Slot::Queued]),
    ] {
        journal.append_record(FROM, &row, Vec::new()).unwrap();
    }
    let len = std::fs::read_dir(dir.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum::<u64>();
    Arc::get_mut(&mut journal)
        .unwrap()
        .agent_bytes
        .insert("agent".to_owned(), len * 5 / 4);
    let gate = Gate::new();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [Action::Hold(Arc::clone(&gate)), Action::Text("a")],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(resources, NonZeroUsize::MIN, NonZeroUsize::MIN, &mut owned);
    sender.enqueue(task()).await;
    gate.started.notified().await;
    let mut deferred = Vec::new();
    journal
        .adopt(FROM, INTO, |_| true, &mut |replacement| {
            sender.replace(replacement, &mut deferred)
        })
        .unwrap();
    assert_eq!(
        deferred
            .iter()
            .map(|task| (task.record.0.get(), task.turn))
            .collect::<Vec<_>>(),
        [(2, TurnId(30))]
    );
    journal
        .append_record(
            OTHER,
            &room_row(
                1,
                40,
                "1700000000.000040",
                200,
                vec![Slot::Generated("o".to_owned())],
            ),
            Vec::new(),
        )
        .unwrap();
    let mut overflowed = Vec::new();

    journal.maintain(
        OTHER,
        SystemTime::UNIX_EPOCH + Duration::from_secs(1),
        1,
        &mut |replacement| sender.replace(replacement, &mut overflowed),
    );
    sender.overflow_all(overflowed);
    sender.overflow_all(deferred);

    assert_eq!(summaries_in(&journal, INTO), [(2, vec![Slot::Queued])]);
    gate.release();
    wait_for_summaries(
        &journal,
        INTO,
        &[(2, vec![Slot::Generated("a".to_owned())])],
    )
    .await;
    assert_eq!(script.calls.load(Ordering::Relaxed), 2);
    owned.shutdown().await;
}

#[tokio::test]
async fn a_continuation_returned_before_a_move_neither_overflows_nor_runs_under_its_old_id() {
    for capacity in [2, 3] {
        let (_dir, journal) = journal();
        journal
            .append_record(
                FROM,
                &room_row(
                    1,
                    5,
                    "1700000000.000010",
                    100,
                    vec![Slot::Generated("c1".to_owned()), Slot::Queued],
                ),
                Vec::new(),
            )
            .unwrap();
        journal
            .append_record(
                INTO,
                &room_row(1, 20, "1700000000.000020", 200, vec![Slot::Queued; 2]),
                Vec::new(),
            )
            .unwrap();
        let gate = Gate::new();
        let (resources, script) = resources(
            Arc::clone(&journal),
            [
                Action::Hold(Arc::clone(&gate)),
                Action::Text("c2"),
                Action::Text("a2"),
            ],
            true,
        );
        let mut owned = JoinSet::new();
        let sender = spawn(
            resources,
            NonZeroUsize::new(capacity).unwrap(),
            NonZeroUsize::MIN,
            &mut owned,
        );
        sender
            .enqueue(SlotTask {
                stem: INTO.to_owned(),
                turn: TurnId(20),
                ..task()
            })
            .await;
        gate.started.notified().await;
        gate.release();
        let deadline = Instant::now() + Duration::from_secs(10);
        while summaries_in(&journal, INTO)[0].1[0] != Slot::Generated("held".to_owned()) {
            assert!(Instant::now() < deadline, "part 1 finished");
            std::thread::sleep(Duration::from_millis(2));
        }
        let mut overflowed = Vec::new();

        journal
            .adopt(FROM, INTO, |_| true, &mut |replacement| {
                sender.replace(replacement, &mut overflowed)
            })
            .unwrap();
        assert!(overflowed.is_empty(), "{overflowed:?}");

        wait_for_summaries(
            &journal,
            INTO,
            &[
                (
                    1,
                    vec![
                        Slot::Generated("c1".to_owned()),
                        Slot::Generated("c2".to_owned()),
                    ],
                ),
                (
                    2,
                    vec![
                        Slot::Generated("held".to_owned()),
                        Slot::Generated("a2".to_owned()),
                    ],
                ),
            ],
        )
        .await;
        assert_eq!(script.calls.load(Ordering::Relaxed), 3, "{capacity}");
        assert_eq!(
            sender.counts.evicted.load(Ordering::Relaxed),
            0,
            "{capacity}"
        );
        owned.shutdown().await;
    }
}

#[tokio::test]
async fn a_task_for_a_turn_no_longer_at_its_id_runs_nothing() {
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (resources, script) = resources(Arc::clone(&journal), [], true);
    let resources = Arc::new(resources);

    let next = run(
        Arc::clone(&resources),
        Queued {
            task: SlotTask {
                turn: TurnId(2),
                ..task()
            },
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .await;

    assert!(matches!(next, Next::Stop));
    assert_eq!(resources.counts.evicted.load(Ordering::Relaxed), 1);
    assert_eq!(slots(&journal), vec![Slot::Queued; 3]);
    assert_eq!(script.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_finished_summary_is_joined_at_once_at_concurrency_two() {
    let (_dir, journal) = journal();
    let mut first = fixture();
    first.summaries = vec![Slot::Queued];
    first.plan.as_mut().unwrap().parts.truncate(1);
    journal.append_record(STEM, &first, Vec::new()).unwrap();
    let mut second = fixture();
    second.id = RecordId(2.try_into().unwrap());
    second.summaries = vec![Slot::Queued; 2];
    second.plan.as_mut().unwrap().parts.truncate(2);
    journal.append_record(STEM, &second, Vec::new()).unwrap();
    let gate = Gate::new();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [
            Action::Hold(Arc::clone(&gate)),
            Action::Text("part1"),
            Action::Text("part2"),
        ],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(2).unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    gate.started.notified().await;
    sender
        .enqueue(SlotTask {
            record: second.id,
            ..task()
        })
        .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
            if matches!(snapshot.records[1].header.summaries[1], Slot::Generated(_)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(slots(&journal), vec![Slot::Running]);
    assert_eq!(script.calls.load(Ordering::Relaxed), 3);
    gate.release();
    wait_for(&journal, |slots| matches!(slots[0], Slot::Generated(_))).await;
    owned.shutdown().await;
}

#[test]
fn a_leftover_loading_marker_keeps_the_chat_it_names() {
    use crate::memory::{
        journal::{Journal, Limits, millis},
        project::{ProjectionInput, project},
    };
    let (dir, journal) = journal();
    let now = SystemTime::now();
    let mut record = fixture();
    record.at_ms = millis(now);
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    drop(journal);
    std::fs::write(dir.path().join("loading.marker"), STEM).unwrap();
    let age = Duration::from_secs(3600);
    let (journal, boot) = Journal::boot(
        dir.path(),
        Limits::of_age(age),
        age,
        64.try_into().unwrap(),
        now,
    )
    .unwrap();
    assert_eq!(boot.reset, 0);
    let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
    let replayed = project(&ProjectionInput {
        thread_reader: None,
        projection: crate::config::memory::JournalProjection::Ladder,
        file: &snapshot.file,
        records: &snapshot.records,
        prior: &[],
        hot_turns: 8,
        max_turns: 8,
        max_bytes: 1024 * 1024,
        model: &record.model,
        assets: None,
    })
    .unwrap()
    .messages;
    assert!(
        replayed
            .iter()
            .any(|message| crate::tests::message_text(message).1.contains("a\n🦀\\\"z")),
        "{replayed:?}"
    );
}

#[tokio::test]
async fn eviction_during_a_run_discards_the_result_and_leaves_no_orphan() {
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let gate = Gate::new();
    let (resources, _script) = resources(
        Arc::clone(&journal),
        [Action::Hold(Arc::clone(&gate))],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    tokio::time::timeout(Duration::from_secs(3), gate.started.notified())
        .await
        .unwrap();
    journal.rewrite_records(STEM, |_| false).unwrap();
    let mut replacement = fixture();
    replacement.turn = TurnId(2);
    replacement.original = vec![dekopon_agent::memory::Item::User(
        dekopon_agent::memory::Kept::new("replacement", 1024),
    )];
    journal
        .append_record(STEM, &replacement, Vec::new())
        .unwrap();
    gate.release();
    tokio::time::timeout(Duration::from_secs(3), async {
        while sender.counts.evicted.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(slots(&journal), vec![Slot::Queued; 3]);
    let current = journal.record_snapshot(STEM, true).unwrap().unwrap();
    assert_eq!(current.records.len(), 1);
    assert_eq!(current.records[0].header.turn, TurnId(2));
    owned.shutdown().await;
}

struct FaultingFactory {
    path: std::path::PathBuf,
    script: Arc<Script>,
    faulted: std::sync::atomic::AtomicBool,
    replaced: Arc<tokio::sync::Notify>,
}
impl ModelFactory for FaultingFactory {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        if !self.faulted.swap(true, Ordering::Relaxed) {
            use std::io::Write as _;
            use std::os::unix::fs::OpenOptionsExt as _;
            let original = std::fs::read(&self.path).unwrap();
            let temporary = self.path.with_extension("fault-test");
            let mut out = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temporary)
                .unwrap();
            out.write_all(&original).unwrap();
            let displaced = std::fs::OpenOptions::new()
                .write(true)
                .open(&self.path)
                .unwrap();
            std::fs::rename(temporary, &self.path).unwrap();
            displaced.set_len(0).unwrap();
            self.replaced.notify_one();
        }
        Ok(Arc::<Script>::clone(&self.script))
    }
}

#[tokio::test]
async fn an_io_error_is_typed() {
    let (dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (mut resources, script) = resources(
        Arc::clone(&journal),
        [Action::Text("second"), Action::Text("third")],
        true,
    );
    let replaced = Arc::new(tokio::sync::Notify::new());
    resources.models = Arc::new(ModelCache::new(Arc::new(FaultingFactory {
        path: dir.path().join(format!("{STEM}.jsonl")),
        script: Arc::clone(&script),
        faulted: std::sync::atomic::AtomicBool::new(false),
        replaced: Arc::clone(&replaced),
    })));
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    // A snapshot opened before the replacement can still read the truncated inode.
    tokio::time::timeout(Duration::from_secs(10), replaced.notified())
        .await
        .expect("faulting factory replaced the journal");
    wait_for(&journal, |slots| matches!(&slots[2], Slot::Generated(_))).await;
    let slots = slots(&journal);
    assert!(failed(
        &slots[0],
        SummaryFailure::Io {
            kind: std::io::ErrorKind::UnexpectedEof
        }
    ));
    assert_eq!(slots[1], Slot::Generated("second".to_owned()));
    assert_eq!(slots[2], Slot::Generated("third".to_owned()));
    assert_eq!(script.calls.load(Ordering::Relaxed), 2);
    owned.shutdown().await;
}

async fn held_listener() -> (
    String,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Receiver<()>,
    JoinSet<()>,
) {
    use tokio::io::AsyncReadExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (seen, requested) = tokio::sync::oneshot::channel();
    let (closed, disconnected) = tokio::sync::oneshot::channel();
    let mut servers = JoinSet::new();
    servers.spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0_u8; 64 * 1024];
        assert!(stream.read(&mut buffer).await.unwrap() > 0);
        seen.send(()).unwrap();
        loop {
            match stream.read(&mut buffer).await {
                Ok(0) => break,
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::BrokenPipe
                    ) =>
                {
                    break;
                }
                Err(error) => panic!("held connection failed: {error}"),
            }
        }
        closed.send(()).unwrap();
    });
    (endpoint, requested, disconnected, servers)
}

pub(crate) fn live_resources(journal: Arc<Journal>, endpoint: &str, timeout_ms: u64) -> Resources {
    let mut routes = RoutingTable::default();
    routes.mount_for_test("summary".to_owned(), Arc::new(serde_json::from_value(serde_json::json!({"kind":"openaiCompatible","name":"summary","endpoint":endpoint,"model":"fixture","effort":"none","modalities":["image"],"timeoutMs":timeout_ms})).unwrap()));
    Resources {
        assets: Arc::new(AssetStore::new(16, Duration::from_secs(3600))),
        journal,
        current: CurrentGeneration::boot(Arc::new(routes), Arc::default()),
        models: Arc::new(ModelCache::new(Arc::new(
            crate::session::ConfiguredModels::default(),
        ))),
        counts: Arc::default(),
        thread_owner: crate::threads::Owner::new(16),
        shell_threads: dekopon_test_support::shell_threads(),
    }
}

#[tokio::test]
async fn a_model_deadline_becomes_timeout() {
    let (_dir, journal) = journal();
    let mut record = fixture();
    record.plan.as_mut().unwrap().parts.truncate(1);
    record.summaries.truncate(1);
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    let (endpoint, seen, closed, mut server) = held_listener().await;
    let mut owned = JoinSet::new();
    let sender = spawn(
        live_resources(Arc::clone(&journal), &endpoint, 200),
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    tokio::time::timeout(Duration::from_secs(3), seen)
        .await
        .unwrap()
        .unwrap();
    wait_for(&journal, |slots| failed(&slots[0], SummaryFailure::Timeout)).await;
    tokio::time::timeout(Duration::from_secs(3), closed)
        .await
        .unwrap()
        .unwrap();
    server.join_next().await.unwrap().unwrap();
    owned.shutdown().await;
}

#[tokio::test]
async fn shutdown_cancels_a_running_summary_call() {
    let (dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (endpoint, seen, closed, mut server) = held_listener().await;
    let mut owned = JoinSet::new();
    let sender = spawn(
        live_resources(Arc::clone(&journal), &endpoint, 60_000),
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    tokio::time::timeout(Duration::from_secs(3), seen)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(slots(&journal)[0], Slot::Running);
    tokio::time::timeout(Duration::from_secs(2), owned.shutdown())
        .await
        .expect("the dispatcher adds no model timeout to shutdown");
    tokio::time::timeout(Duration::from_secs(2), closed)
        .await
        .unwrap()
        .unwrap();
    server.join_next().await.unwrap().unwrap();
    assert_eq!(slots(&journal)[0], Slot::Running);
    drop(sender);
    drop(journal);
    let (reopened, boot) = Journal::open_records(
        dir.path(),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        64.try_into().unwrap(),
    )
    .unwrap();
    assert_eq!(boot.requeued, 1);
    assert_eq!(boot.tasks.len(), 1);
    assert_eq!(slots(&reopened)[0], Slot::Queued);
}

#[tokio::test]
async fn a_restart_mid_summary_requeues_and_resumes_from_the_original() {
    use dekopon_agent::memory_tools::Rung;
    let (dir, journal) = journal();
    let mut record = fixture();
    use crate::children::tests::{claim, direct};
    let caller = claim(
        "reviewer",
        dekopon_broker_protocol::ChatTransportKind::Local,
        direct("first"),
        None,
    );
    record.plan.as_mut().unwrap().claim = Some(caller.clone());
    record.summaries[0] = Slot::Running;
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    journal
        .write_pin(
            STEM,
            super::super::record::PinLine {
                at_ms: 2,
                record: record.id,
                pin: Some(Rung::Native),
                subject: Subject::Record,
            },
        )
        .unwrap();
    journal
        .write_choice(
            STEM,
            super::super::record::ChoiceLine {
                at_ms: 3,
                record: record.id,
                choice: Rung::Metadata,
            },
        )
        .unwrap();
    drop(journal);
    let unloadable = dir
        .path()
        .join(format!("reviewer/{}.jsonl", "e".repeat(64)));
    std::fs::write(&unloadable, b"{\"b\":[]}\n{broken\n").unwrap();
    let (journal, boot) = Journal::open_records(
        dir.path(),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        64.try_into().unwrap(),
    )
    .unwrap();
    assert_eq!(boot.requeued, 1);
    assert_eq!(boot.tasks.len(), 1);
    assert!(!unloadable.exists());
    let journal = Arc::new(journal);
    journal.rewrite_records(STEM, |_| true).unwrap();
    let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
    assert_eq!(
        snapshot.records[0].header.plan.as_ref().unwrap().model,
        "summary"
    );
    assert_eq!(snapshot.records[0].header.pin, Some(Rung::Native));
    assert_eq!(snapshot.records[0].header.choice, Some(Rung::Metadata));
    let (resources, script) = resources(
        Arc::clone(&journal),
        [
            Action::Text("one"),
            Action::Text("two"),
            Action::Text("🦀abcdef"),
        ],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(1).unwrap(),
        &mut owned,
    );
    let (capture, _guard) = crate::tests::capture_spans();
    crate::enqueue_boot(&sender, boot).await;
    let startup =
        capture.events_where("dekopon_gatewayd", &[("message", "gateway.memory.startup")]);
    assert_eq!(startup.len(), 1);
    for (field, value) in [
        ("memory.journals.reset", "1"),
        ("memory.slots.requeued", "1"),
        ("memory.slots.enqueued", "1"),
        ("memory.slots.overflowed", "0"),
    ] {
        assert_eq!(startup[0].field(field), Some(value), "{field}");
    }
    wait_for(&journal, |slots| {
        slots.iter().all(|slot| matches!(slot, Slot::Generated(_)))
    })
    .await;
    assert_eq!(
        slots(&journal),
        ["one", "two", "🦀abcd"].map(|text| Slot::Generated(text.to_owned()))
    );
    assert_eq!(*script.callers.lock(), vec![caller; 3]);
    assert_eq!(script.calls.load(Ordering::Relaxed), 3);
    assert!(script.inputs.lock()[0].contains("a\n🦀\\\"z"));
    owned.shutdown().await;
}

fn summary_turn() -> super::super::record::TurnRecord {
    use dekopon_agent::memory::{Call, Exchange, Item, Kept, Outcome, Reasoning, Tool, ToolResult};

    let kept = |text| Kept::new(text, 1024);
    let mut turn = record(1, "What is 4+2", 2);
    turn.original.extend([
        Item::Assistant(kept("6")),
        Item::Exchange(Exchange {
            call: Call {
                id: "call".into(),
                tool: Tool::Bash,
                arguments: kept(r#"{"command":"echo 6"}"#),
            },
            result: ToolResult {
                outcome: Outcome::Exit(0),
                text: kept("6"),
                receipt: None,
            },
        }),
        Item::Steer(kept("check")),
        Item::Reasoning(Reasoning::Plain(kept("café\nagain"))),
    ]);
    turn
}

fn assert_summary_request(script: &Script, source: &str, earlier: &str) {
    let inputs = script.inputs.lock();
    assert_eq!(inputs.len(), 1);
    let (_, request) = inputs[0].split_once("Source:\n").unwrap();
    assert_eq!(request, format!("{source}\nEarlier parts:\n{earlier}"));
}

#[tokio::test]
async fn summary_requests_keep_turn_items_in_order_across_restart() {
    let (dir, journal) = journal();
    journal
        .append_record(STEM, &summary_turn(), Vec::new())
        .unwrap();
    let source = concat!(
        "User: What is 4+2\nAssistant: 6\n",
        "Tool arguments: {\"command\":\"echo 6\"}\nTool result: 6\n",
        "User steering: check\nAssistant reasoning: café\nagain",
    );
    let (first, script) = resources(journal, [Action::Text("one")], true);
    assert!(matches!(
        run_part(&Arc::new(first), 1, 1).await,
        Next::Continue(_)
    ));
    assert_summary_request(&script, source, "");

    let (reopened, mut boot) = Journal::open_records(
        dir.path(),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        64.try_into().unwrap(),
    )
    .unwrap();
    let (second, script) = resources(Arc::new(reopened), [Action::Text("two")], true);
    assert_eq!(boot.tasks.len(), 1);
    let task = boot.tasks.pop().unwrap();
    assert_eq!(task.part.get(), 2);
    run(
        Arc::new(second),
        Queued {
            task,
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .await;
    assert_summary_request(&script, source, "one");
}

#[tokio::test]
async fn summary_source_spends_its_byte_limit_on_labeled_prose_before_tools() {
    let prose = "User: What is 4+2\nAssistant: 6\nUser steering: check\nAssistant reasoning: café";
    for (cap, expected) in [
        (6, ""),
        (prose.len() - 1, prose.strip_suffix('é').unwrap()),
        (prose.len() + 1, prose),
        (
            112,
            concat!(
                "User: What is 4+2\nAssistant: 6\nTool arguments: {\"cut\":20}\n",
                "User steering: check\nAssistant reasoning: café\nagain",
            ),
        ),
    ] {
        let (_dir, journal) = journal();
        let mut turn = summary_turn();
        turn.plan.as_mut().unwrap().max_input_bytes =
            u32::try_from(cap).unwrap().try_into().unwrap();
        journal.append_record(STEM, &turn, Vec::new()).unwrap();
        let (first, script) = resources(journal, [Action::Text("one")], true);
        run_part(&Arc::new(first), 1, 1).await;
        assert_summary_request(&script, expected, "");
    }
}

#[test]
fn summary_input_keeps_originals_as_bounded_held_file_slices() {
    use dekopon_agent::memory::{Item, Kept};
    let (_dir, journal) = journal();
    let mut record = fixture();
    record.original = vec![Item::User(Kept::new(
        &"source-canary-é\n".repeat(100_000),
        usize::MAX,
    ))];
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    let snapshot = journal.record_snapshot(STEM, false).unwrap().unwrap();
    let input = super::input(&snapshot, &snapshot.records[0], 128 * 1024).unwrap();
    assert!(input.iter().map(text_bytes).sum::<usize>() <= 128 * 1024);
    let [Text::Owned(label), Text::File { file, len, .. }] = input.as_slice() else {
        panic!("original stays in journal");
    };
    assert_eq!(label, "User: ");
    assert!(Arc::ptr_eq(file, &snapshot.file));
    assert!(*len > 0 && *len <= 128 * 1024);
}

#[test]
fn runtime_overflow_preserves_terminal_slots_and_counts_only_changed_slots() {
    let (_dir, journal) = journal();
    let mut record = fixture();
    let old_error = error_slot(SummaryFailure::Timeout, "old failure");
    record
        .plan
        .as_mut()
        .unwrap()
        .parts
        .push(8.try_into().unwrap());
    record.summaries = vec![
        Slot::Running,
        Slot::Generated("kept".to_owned()),
        Slot::Queued,
        old_error.clone(),
    ];
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    assert_eq!(
        mark_later(
            &journal,
            &task(),
            record.turn,
            SummaryFailure::Overflow,
            "overflow"
        )
        .unwrap(),
        2
    );
    let after = slots(&journal);
    assert!(failed(&after[0], SummaryFailure::Overflow));
    assert_eq!(after[1], Slot::Generated("kept".to_owned()));
    assert!(failed(&after[2], SummaryFailure::Overflow));
    assert_eq!(after[3], old_error);
    assert_eq!(
        mark_later(
            &journal,
            &task(),
            record.turn,
            SummaryFailure::Overflow,
            "overflow"
        )
        .unwrap(),
        0
    );
    assert_eq!(slots(&journal), after);
}

#[tokio::test]
async fn recovery_skips_a_finalized_middle_part_and_resumes_later_queued_work() {
    let (_dir, journal) = journal();
    let mut record = fixture();
    record.summaries = vec![
        Slot::Running,
        Slot::Generated("6 kept".to_owned()),
        Slot::Queued,
    ];
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    let boot = journal.load_summary_tasks(64.try_into().unwrap()).unwrap();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [Action::Text("first 2"), Action::Text("third")],
        true,
    );
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        64.try_into().unwrap(),
        1.try_into().unwrap(),
        &mut owned,
    );
    assert_eq!(boot.tasks.len(), 1);
    for task in boot.tasks {
        sender.enqueue(task).await;
    }
    wait_for(&journal, |slots| matches!(slots[2], Slot::Generated(_))).await;
    assert_eq!(
        slots(&journal),
        vec![
            Slot::Generated("first 2".to_owned()),
            Slot::Generated("6 kept".to_owned()),
            Slot::Generated("third".to_owned())
        ]
    );
    assert_eq!(script.calls.load(Ordering::Relaxed), 2);
    assert!(script.inputs.lock()[1].ends_with("Earlier parts:\nfirst 2\n6 kept"));
    owned.shutdown().await;
}

#[tokio::test]
async fn a_continuation_never_bypasses_a_running_middle_part() {
    let (_dir, journal) = journal();
    let mut record = fixture();
    record.summaries = vec![Slot::Queued, Slot::Running, Slot::Queued];
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    let (resources, script) = resources(Arc::clone(&journal), [Action::Text("first")], true);
    let next = run(
        Arc::new(resources),
        Queued {
            task: task(),
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .await;
    assert!(matches!(next, Next::Stop));
    assert_eq!(slots(&journal)[1..], [Slot::Running, Slot::Queued]);
    assert_eq!(script.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_transport_content_filter_refusal_stops_the_summary_chain_after_one_call() {
    use tokio::io::AsyncWriteExt as _;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/prefix", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let mut server = JoinSet::new();
    server.spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (path, headers, body) = crate::tests::read_http_request_parts(&mut stream).await.unwrap();
            assert_eq!(path, "/prefix/chat/completions");
            assert!(!headers.to_ascii_lowercase().contains("authorization:"));
            let body: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(body["model"], "fixture");
            assert_eq!(body["reasoning_effort"], "none");
            assert_eq!(body["stream"], true);
            counted.fetch_add(1, Ordering::Relaxed);
            let body = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\ndata: [DONE]\n\n";
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            stream.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let mut owned = JoinSet::new();
    let sender = spawn(
        live_resources(Arc::clone(&journal), &endpoint, 2_000),
        4.try_into().unwrap(),
        1.try_into().unwrap(),
        &mut owned,
    );
    sender.enqueue(task()).await;
    wait_for(&journal, |slots| {
        slots.iter().all(|slot| !slot.is_pending())
    })
    .await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(
        slots(&journal)
            .iter()
            .all(|slot| failed(slot, SummaryFailure::Refused))
    );
    owned.shutdown().await;
    server.shutdown().await;
}

fn record(id: u64, user: &str, parts: usize) -> super::super::record::TurnRecord {
    let mut record = fixture();
    record.id = RecordId(id.try_into().unwrap());
    record.turn = TurnId(id);
    record.original = vec![dekopon_agent::memory::Item::User(
        dekopon_agent::memory::Kept::new(user, usize::MAX),
    )];
    record.summaries = vec![Slot::Queued; parts];
    record.plan.as_mut().unwrap().parts.truncate(parts);
    if parts == 0 {
        record.plan = None;
    }
    record
}

fn projection(
    journal: &Journal,
    prior: &[super::super::project::PriorRecord],
    max_turns: usize,
    max_bytes: usize,
) -> super::super::project::Projected {
    projection_in_mode(
        journal,
        prior,
        max_turns,
        max_bytes,
        crate::config::memory::JournalProjection::Ladder,
    )
}

fn projection_in_mode(
    journal: &Journal,
    prior: &[super::super::project::PriorRecord],
    max_turns: usize,
    max_bytes: usize,
    mode: crate::config::memory::JournalProjection,
) -> super::super::project::Projected {
    let snapshot = journal.record_snapshot(STEM, false).unwrap().unwrap();
    super::super::project::project(&super::super::project::ProjectionInput {
        thread_reader: None,
        projection: mode,
        file: &snapshot.file,
        records: &snapshot.records,
        prior,
        hot_turns: 1,
        max_turns,
        max_bytes,
        model: &fixture().model,
        assets: None,
    })
    .unwrap()
}

fn projected_text(projected: &super::super::project::Projected) -> String {
    projected
        .messages
        .iter()
        .map(|message| crate::tests::message_text(message).1)
        .collect()
}

async fn run_part(resources: &Arc<Resources>, record: u64, part: u8) -> Next {
    run(
        Arc::clone(resources),
        Queued {
            task: SlotTask {
                record: RecordId(record.try_into().unwrap()),
                turn: TurnId(record),
                part: NonZeroU8::new(part).unwrap(),
                ..task()
            },
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .await
}

fn summaries_of(journal: &Journal, record: u64) -> Vec<Slot> {
    journal
        .record_snapshot(STEM, true)
        .unwrap()
        .unwrap()
        .records
        .into_iter()
        .find(|head| head.header.id.0.get() == record)
        .unwrap()
        .header
        .summaries
}

#[tokio::test]
async fn a_failing_or_refusing_summarizer_leaves_errors_not_fakes() {
    let (_dir, journal) = journal();
    journal
        .append_record(
            STEM,
            &record(1, &"refused-original ".repeat(90), 2),
            Vec::new(),
        )
        .unwrap();
    journal
        .append_record(
            STEM,
            &record(2, &"failed-original ".repeat(90), 2),
            Vec::new(),
        )
        .unwrap();
    journal
        .append_record(STEM, &record(3, "hot", 0), Vec::new())
        .unwrap();
    let (resources, script) = resources(
        Arc::clone(&journal),
        [Action::Refused, Action::Failed, Action::Timeout],
        true,
    );
    let resources = Arc::new(resources);
    assert!(matches!(run_part(&resources, 1, 1).await, Next::Stop));
    assert!(matches!(
        run_part(&resources, 2, 1).await,
        Next::Continue(_)
    ));
    assert!(matches!(run_part(&resources, 2, 2).await, Next::Stop));
    assert_eq!(script.calls.load(Ordering::Relaxed), 3);
    assert!(
        summaries_of(&journal, 1)
            .iter()
            .all(|slot| failed(slot, SummaryFailure::Refused))
    );
    let second = summaries_of(&journal, 2);
    assert!(failed(&second[0], SummaryFailure::ModelFailed));
    assert!(failed(&second[1], SummaryFailure::Timeout));
    for (max_bytes, native, metadata) in [(64 * 1024, 3, 0), (2000, 2, 1)] {
        let projected = projection(&journal, &[], 8, max_bytes);
        assert_eq!(
            projected.rungs,
            super::super::project::RungCounts {
                native,
                summary: 0,
                metadata
            }
        );
        let text = projected_text(&projected);
        assert!(!text.contains("fake summary error"), "{text}");
        assert!(!text.contains("summary 1/"), "{text}");
    }
}

#[test]
fn native_only_retains_originals_across_the_hot_edge_and_reload() {
    use crate::config::memory::JournalProjection::NativeOnly;

    let (_dir, journal) = journal();
    let mut older = record(1, "older original", 1);
    older.summaries[0] = Slot::Generated("stored summary".to_owned());
    journal.append_record(STEM, &older, Vec::new()).unwrap();
    journal
        .append_record(STEM, &record(2, "newer original", 0), Vec::new())
        .unwrap();

    let ladder = projection(&journal, &[], 8, 64 * 1024);
    assert_eq!(ladder.rungs.summary, 1);

    let native = projection_in_mode(&journal, &ladder.prior, 8, 64 * 1024, NativeOnly);
    assert_eq!(native.rungs.native, 2);
    assert_eq!(projected_text(&native), "older originalnewer original");
    assert_eq!(
        projected_text(&projection_in_mode(&journal, &[], 8, 64 * 1024, NativeOnly)),
        projected_text(&native),
    );

    journal
        .append_record(STEM, &record(3, "appended original", 0), Vec::new())
        .unwrap();

    let appended = projection_in_mode(&journal, &native.prior, 8, 64 * 1024, NativeOnly);
    assert!(!appended.repacked);
    assert_eq!(
        projected_text(&appended),
        "older originalnewer originalappended original",
    );

    let pressure = projection_in_mode(&journal, &appended.prior, 8, 36, NativeOnly);
    assert!(pressure.repacked);
    assert_eq!(pressure.omitted, [older.id]);
    assert_eq!(projected_text(&pressure), "newer originalappended original");
    assert_eq!(
        summaries_of(&journal, 1),
        vec![Slot::Generated("stored summary".to_owned())],
    );
    assert_eq!(
        projection(&journal, &pressure.prior, 8, 64 * 1024)
            .rungs
            .summary,
        1
    );
}

#[tokio::test]
async fn a_late_summary_waits_for_the_next_repack() {
    let (_dir, journal) = journal();
    journal
        .append_record(STEM, &record(1, &"older ".repeat(700), 1), Vec::new())
        .unwrap();
    journal
        .append_record(STEM, &record(2, "middle", 0), Vec::new())
        .unwrap();
    journal
        .append_record(STEM, &record(3, "newest", 0), Vec::new())
        .unwrap();
    let first = projection(&journal, &[], 8, 64 * 1024);
    assert!(!first.repacked);
    assert_eq!(first.prior[0].rung, Some(Rung::Native));
    let (resources, _script) = resources(Arc::clone(&journal), [Action::Text("late")], true);
    assert!(matches!(
        run_part(&Arc::new(resources), 1, 1).await,
        Next::Stop
    ));
    assert_eq!(
        summaries_of(&journal, 1),
        vec![Slot::Generated("late".to_owned())]
    );
    let unchanged = projection(&journal, &first.prior, 8, 64 * 1024);
    assert!(!unchanged.repacked);
    assert_eq!(unchanged.prior, first.prior);
    assert_eq!(projected_text(&unchanged), projected_text(&first));
    let repacked = projection(&journal, &unchanged.prior, 8, first.bytes as usize - 1);
    assert!(repacked.repacked);
    assert_eq!(
        repacked.prior[0].rung,
        Some(Rung::Summary(NonZeroU8::new(1).unwrap()))
    );
    assert_eq!(repacked.rungs.summary, 1);
    assert!(projected_text(&repacked).contains("\nlate"));
}

struct Chooses(&'static str);
impl dekopon_shell::CapabilityInvoker for Chooses {
    fn granted(&self) -> Vec<String> {
        vec!["memory-decide.choose".to_owned()]
    }
    fn invoke(
        &self,
        _proposal: dekopon_shell::CommandProposal,
        streams: dekopon_shell::Streams,
        _tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::CapabilityCallResult {
        use std::io::Write as _;
        std::fs::File::from(streams.stdout)
            .write_all(format!("{{\"choice\":\"{}\"}}", self.0).as_bytes())
            .unwrap();
        dekopon_shell::CapabilityCallResult::Succeeded
    }
}

fn decided(journal: &Journal, answer: &'static str) -> Option<super::super::record::ChoiceLine> {
    let snapshot = journal.record_snapshot(STEM, false).unwrap().unwrap();
    let record = super::super::project::decider_candidate(&snapshot.records, 1)?;
    let runtime = dekopon_agent::ShellRuntime {
        invoker: Chooses(answer),
        limits: dekopon_process::Limits::default(),
        calls: dekopon_process::CallBudget::new(4),
        threads: dekopon_test_support::shell_threads(),
    };
    let choose = || {
        super::super::decider::choose(
            &runtime,
            &crate::config::memory::Decider {
                capability: "memory-decide.choose".to_owned(),
                backend: "fixture".to_owned(),
                model: "fixture".to_owned(),
                require_probabilities: false,
            },
            record,
            &super::super::project::decider_labels(record),
            &super::super::decider::evidence(&snapshot.records, 10),
            10,
        )
    };
    tokio::task::block_in_place(choose)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_decider_waits_for_final_slots() {
    let (_dir, journal) = journal();
    journal
        .append_record(STEM, &record(1, "leaving", 2), Vec::new())
        .unwrap();
    journal
        .append_record(STEM, &record(2, "hot", 0), Vec::new())
        .unwrap();
    assert!(decided(&journal, "summary-2").is_none());
    let (resources, _script) = resources(
        Arc::clone(&journal),
        [Action::Text("first"), Action::Text("second")],
        true,
    );
    let resources = Arc::new(resources);
    assert!(matches!(
        run_part(&resources, 1, 1).await,
        Next::Continue(_)
    ));
    assert_eq!(
        summaries_of(&journal, 1),
        vec![Slot::Generated("first".to_owned()), Slot::Queued]
    );
    assert!(decided(&journal, "summary-1").is_none());
    assert!(matches!(run_part(&resources, 1, 2).await, Next::Stop));
    let choice = decided(&journal, "summary-2").expect("a final record is asked");
    assert_eq!(choice.record, RecordId(1.try_into().unwrap()));
    assert_eq!(choice.choice, Rung::Summary(NonZeroU8::new(2).unwrap()));
}

#[test]
fn a_record_without_generated_summaries_is_never_asked() {
    let (_dir, journal) = journal();
    let mut errored = record(1, "errored-original", 2);
    errored.summaries = vec![error_slot(SummaryFailure::Timeout, "timeout"); 2];
    journal.append_record(STEM, &errored, Vec::new()).unwrap();
    journal
        .append_record(STEM, &record(2, "unplanned-original", 0), Vec::new())
        .unwrap();
    journal
        .append_record(STEM, &record(3, "hot", 0), Vec::new())
        .unwrap();
    assert!(decided(&journal, "metadata").is_none());
    let projected = projection(&journal, &[], 8, 64 * 1024);
    assert_eq!(projected.prior[0].rung, Some(Rung::Native));
    assert_eq!(projected.prior[1].rung, Some(Rung::Native));
    let text = projected_text(&projected);
    assert!(text.contains("errored-original") && text.contains("unplanned-original"));
}

fn window_projection(
    journal: &Journal,
    prior: &[super::super::project::PriorRecord],
    (hot_turns, max_turns, max_bytes): (usize, usize, usize),
) -> (super::super::project::Projected, Vec<RecordId>) {
    let mut snapshot = journal.record_snapshot(STEM, false).unwrap().unwrap();
    let walked = snapshot.records.len().saturating_sub(max_turns * 2);
    snapshot.records.drain(..walked);
    let projected = super::super::project::project(&super::super::project::ProjectionInput {
        thread_reader: None,
        projection: crate::config::memory::JournalProjection::Ladder,
        file: &snapshot.file,
        records: &snapshot.records,
        prior,
        hot_turns,
        max_turns,
        max_bytes,
        model: &fixture().model,
        assets: None,
    })
    .unwrap();
    let ids = snapshot.records.iter().map(|head| head.header.id).collect();
    (projected, ids)
}

#[test]
fn consecutive_turns_differ_at_the_hot_edge_only() {
    const MAX_TURNS: usize = 4;
    let (_dir, journal) = journal();
    let mut previous: Option<super::super::project::Projected> = None;
    let mut held_below_pin = 0;
    for turn in 1..=(3 * MAX_TURNS) as u64 {
        journal
            .append_record(
                STEM,
                &record(turn, &format!("turn {turn} {}", "x".repeat(300)), 0),
                Vec::new(),
            )
            .unwrap();
        if turn == 4 {
            journal
                .write_pin(
                    STEM,
                    super::super::record::PinLine {
                        at_ms: 4,
                        record: RecordId(1.try_into().unwrap()),
                        pin: Some(Rung::Native),
                        subject: Subject::Record,
                    },
                )
                .unwrap();
        }
        let prior = previous
            .as_ref()
            .map_or(&[][..], |projected| &projected.prior);
        let (projected, _ids) = window_projection(&journal, prior, (2, MAX_TURNS, 1_200));
        if let Some(previous) = &previous {
            assert!(
                !(previous.repacked && projected.repacked),
                "turn {turn} repacked right after a repack"
            );
            if !projected.repacked {
                for now in &projected.prior {
                    if let Some(before) = previous
                        .prior
                        .iter()
                        .find(|before| before.record == now.record)
                        .filter(|before| before.hot == now.hot && before.pin == now.pin)
                    {
                        assert_eq!(before.rung, now.rung, "turn {turn}: {:?}", now.record);
                    }
                }
            }
        }
        if let Some(pinned) = projected
            .prior
            .iter()
            .find(|prior| prior.record.0.get() == 1 && prior.pin == Some(Rung::Native))
            && pinned.rung != Some(Rung::Native)
        {
            held_below_pin += 1;
        }
        previous = Some(projected);
    }
    assert!(
        held_below_pin >= 2,
        "the pinned record was held below its pin"
    );
}

#[test]
fn a_turn_never_silently_disappears() {
    let (_dir, journal) = journal();
    let mut summarized = record(1, &"summarized ".repeat(80), 1);
    summarized.summaries = vec![Slot::Generated("a generated summary".to_owned())];
    journal
        .append_record(STEM, &summarized, Vec::new())
        .unwrap();
    for id in 2..=6 {
        journal
            .append_record(STEM, &record(id, &"older ".repeat(120), 0), Vec::new())
            .unwrap();
    }
    let mut budget = 64 * 1024;
    loop {
        let (projected, ids) = window_projection(&journal, &[], (2, 12, budget));
        let shown = projected.rungs.native + projected.rungs.summary + projected.rungs.metadata;
        assert_eq!(
            shown as usize + projected.omitted.len(),
            ids.len(),
            "budget {budget}"
        );
        assert!(projected.omitted.iter().all(|id| ids.contains(id)));
        if budget == 1 {
            break;
        }
        budget = (budget / 2).max(1);
    }
}

#[tokio::test]
async fn each_slot_change_is_one_transition_event_inside_its_span() {
    let (capture, _guard) = crate::tests::capture_spans();
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (resources, _script) = resources(Arc::clone(&journal), [Action::Text("summary")], true);
    run(
        Arc::new(resources),
        Queued {
            task: task(),
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .await;
    let transitions: Vec<_> = capture
        .records()
        .into_iter()
        .filter(|record| record.field("message") == Some("gateway.memory.summary.transition"))
        .collect();
    assert_eq!(
        transitions
            .iter()
            .map(|record| (
                record.field("memory.summary.from").unwrap(),
                record.field("memory.summary.to").unwrap()
            ))
            .collect::<Vec<_>>(),
        [("queued", "running"), ("running", "generated")]
    );
    assert!(
        transitions
            .iter()
            .all(|record| record.parent() == Some("memory.summarize"))
    );
    assert_eq!(transitions[1].field("memory.summary.bytes"), Some("7"));
    assert_eq!(transitions[1].field("memory.summary.text"), Some("summary"));
}

#[tokio::test]
async fn an_overflowed_part_logs_one_drop_per_later_part() {
    let (capture, _guard) = crate::tests::capture_spans();
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let sender = Sender {
        cancel: watch::channel(false).0,
        queue: Queue::new(1),
        journal: Arc::clone(&journal),
        counts: Arc::default(),
        assets: Arc::new(AssetStore::new(16, Duration::from_secs(3600))),
        in_flight: Arc::new(dekopon_concurrency::Mutex::new(
            "memory.reservations",
            Default::default(),
        )),
        asset_limit: 0,
    };
    sender.enqueue(task()).await;
    sender.enqueue(task()).await;
    assert!(
        slots(&journal)
            .iter()
            .all(|slot| failed(slot, SummaryFailure::Overflow))
    );
    assert_eq!(sender.counts.overflowed.load(Ordering::Relaxed), 3);
    let records = capture.records();
    for (event, field, value) in [
        (
            "gateway.memory.summary.dropped",
            "memory.summary.failure",
            "overflow",
        ),
        (
            "gateway.memory.summary.transition",
            "memory.summary.to",
            "error",
        ),
    ] {
        let parts: Vec<_> = records
            .iter()
            .filter(|record| record.field("message") == Some(event))
            .map(|record| {
                assert_eq!(record.field(field), Some(value));
                assert_eq!(record.parent(), Some("memory.summarize"));
                record.field("memory.summary.part").unwrap().to_owned()
            })
            .collect();
        assert_eq!(parts, ["1", "2", "3"], "{event}");
    }
}

#[tokio::test]
async fn a_summary_at_the_shell_thread_cap_is_refused_before_calling_the_model() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let before = slots(&journal);
    let (mut resources, script) =
        resources(Arc::clone(&journal), [Action::Text("must not run")], true);
    resources.shell_threads =
        dekopon_process::ShellThreads::new(1, tokio::runtime::Handle::current());
    resources.thread_owner = crate::threads::Owner::new(1);
    let held = resources.shell_threads.reserve::<1>().unwrap();
    let resources = Arc::new(resources);
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(capture.clone()));
    let next = run(
        Arc::clone(&resources),
        Queued {
            task: task(),
            since: Instant::now(),
        },
        watch::channel(false).1,
    )
    .with_subscriber(subscriber)
    .await;
    assert!(matches!(next, Next::Stop));
    assert_eq!(script.calls.load(Ordering::Relaxed), 0);
    assert_eq!(slots(&journal), before);
    let records = capture.records();
    let refused = records
        .iter()
        .filter(|record| record.field("message") == Some("gateway.memory.summary.refused"))
        .collect::<Vec<_>>();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].field("error.type"), Some("shell-threads"));
    assert_eq!(refused[0].field("limit.maximum"), Some("1"));
    assert_eq!(refused[0].field("memory.summary.part"), Some("1"));
    drop(held);
    assert!(resources.shell_threads.reserve::<1>().is_ok());
    assert!(
        resources
            .thread_owner
            .reserve(&resources.shell_threads)
            .is_ok()
    );
    resources.thread_owner.shutdown().await;
}

#[tokio::test]
async fn stopping_before_dispatch_starts_joins_without_running_queued_work() {
    let (_dir, journal) = journal();
    journal.append_record(STEM, &fixture(), Vec::new()).unwrap();
    let (resources, script) = resources(journal, [Action::Text("must not run")], true);
    let mut owned = JoinSet::new();
    let sender = spawn(
        resources,
        4.try_into().unwrap(),
        1.try_into().unwrap(),
        &mut owned,
    );
    sender.admit(task(), &mut Vec::new());
    sender.stop();
    tokio::time::timeout(Duration::from_secs(2), owned.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(owned.is_empty());
    assert_eq!(script.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn passive_quotes_stay_out_of_generated_accounts_and_keep_their_source_on_recall() {
    use crate::memory::journal::{
        records::Audience,
        tools::{Admission, JournalMemoryTools},
    };
    use dekopon_agent::memory::{Item, Quote, Unregistered};
    use dekopon_agent::memory_tools::{MemoryRead, MemoryRefusal, MemoryTools, Target};
    let (dir, journal) = journal();
    let quote = Quote {
        by: Unregistered {
            speaker: "Nemi".into(),
            source: "GitHub comment on https://github.com/acme/widget/issues/17#issuecomment-42"
                .into(),
        },
        words: serde_json::json!("Nine.\nCancel the return trip.").to_string(),
    };
    let mut first = record(1, &"When did it leave? ".repeat(200), 1);
    first.original.insert(0, Item::Quote(quote.clone()));
    first.at_ms = crate::memory::journal::millis(std::time::SystemTime::now());
    first.room_message =
        room_row(1, 1, "1700000000.000010", first.at_ms, vec![Slot::Queued]).room_message;
    journal.append_record(FROM, &first, Vec::new()).unwrap();
    drop(journal);
    let (journal, _) = Journal::open_records(
        dir.path(),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        64.try_into().unwrap(),
    )
    .unwrap();
    let journal = Arc::new(journal);
    journal.adopt(FROM, STEM, |_| true, &mut |_| {}).unwrap();
    let hot = projection(&journal, &[], 8, 8192);
    let trimmed = projection(&journal, &hot.prior, 8, (hot.bytes - 1) as usize);
    let shown = projected_text(&trimmed);
    assert!(
        shown.contains(&quote.by.header())
            && !shown.contains("Cancel")
            && shown.contains("When did it leave?")
    );
    journal
        .append_record(STEM, &record(2, "follow up", 0), Vec::new())
        .unwrap();
    let native = projection(&journal, &[], 8, 8192);
    assert!(projected_text(&native).contains(&quote.render()));
    let (resources, script) = resources(Arc::clone(&journal), [Action::Text("asked")], true);
    assert!(matches!(
        run_part(&Arc::new(resources), 1, 1).await,
        Next::Stop
    ));
    let inputs = script.inputs.lock();
    assert!(inputs[0].contains("When did it leave?"));
    assert!(!inputs[0].contains("Cancel") && !inputs[0].contains("Nemi"));
    let summary = projection(&journal, &native.prior, 8, 1024);
    let projected = projected_text(&summary);
    assert!(
        projected.contains("Generated account of mixed material") && projected.contains("asked"),
        "{projected}"
    );
    assert!(projected.contains(&quote.render()));
    assert!(summary.bytes <= 1024);
    let small = projection(&journal, &summary.prior, 8, (summary.bytes - 1) as usize);
    let small = projected_text(&small);
    assert!(
        small.contains(&quote.by.header()) && !small.contains("Cancel"),
        "{small}"
    );
    let tools = JournalMemoryTools::new(
        &journal,
        STEM.into(),
        Admission {
            audience: Audience::SlackRoom(first.grant),
            horizon_ms: 0,
        },
    );
    let target = Target::Record(1);
    let read = |end| tools.read(target, "native", Some((0, end)));
    let end = quote.render().len() as u64;
    assert!(
        matches!(read(end - 1), Err(MemoryRefusal::SplitQuote { start: 0, end: n }) if n == end)
    );
    assert!(
        matches!(read(end), Ok(MemoryRead::Quoted(full)) if full == format!("{}\n{}",crate::session::quotes::REMINDER,quote.render()))
    );
    let Ok(MemoryRead::Quoted(account)) = tools.read(target, "summary-1", Some((0, 3))) else {
        panic!("missing marked summary");
    };
    assert!(account.contains("Generated account of mixed material"));
    assert!(account.contains(&quote.by.header()) && account.ends_with("ask"));
}

#[tokio::test]
async fn queued_summaries_resolve_current_chat_mounts_or_only_root_after_restart() {
    use crate::children::tests::{claim, direct};
    use crate::tests::{active_routes, catalog_root, document, resolved};
    use serde_json::json;
    let root = catalog_root();
    let mut doc = document(root.path());
    doc["models"]["summary"] = doc["models"]["local-qwen"].clone();
    doc["models"]["summary"]["classes"] = json!([]);
    doc["models"]["summary"]["mount"] = json!(false);
    let path = "/fauxlack/dev/dm";
    doc["routes"][path]["models"] = json!(["summary"]);
    let mounted = Arc::new(active_routes(&resolved(root.path(), &doc).await));
    doc["routes"][path]["models"] = json!([]);
    let removed = Arc::new(active_routes(&resolved(root.path(), &doc).await));
    doc["routes"]["/"] = json!({"models":["summary"]});
    let global = Arc::new(active_routes(&resolved(root.path(), &doc).await));
    let chat = claim(
        "reviewer",
        dekopon_broker_protocol::ChatTransportKind::Fauxlack,
        direct("dev"),
        None,
    );
    let mut lost = chat.clone();
    lost.scope.as_mut().unwrap().transport = "gone".parse().unwrap();
    for (saved, current, allowed) in [
        (Some(chat.clone()), &mounted, true),
        (Some(chat), &removed, false),
        (Some(lost), &mounted, false),
        (None, &mounted, false),
        (None, &global, true),
    ] {
        let (_dir, journal) = journal();
        let mut row = fixture();
        row.plan.as_mut().unwrap().claim = saved;
        journal.append_record(STEM, &row, Vec::new()).unwrap();
        let (resources, script) = resources(Arc::clone(&journal), [Action::Text("ok")], false);
        resources
            .current
            .replace_routes_for_test(Arc::clone(&mounted));
        let mut boot = journal.load_summary_tasks(64.try_into().unwrap()).unwrap();
        resources
            .current
            .replace_routes_for_test(Arc::clone(current));
        let next = run(
            Arc::new(resources),
            Queued {
                task: boot.tasks.pop().unwrap(),
                since: Instant::now(),
            },
            watch::channel(false).1,
        )
        .await;
        assert_eq!(script.calls.load(Ordering::Relaxed), usize::from(allowed));
        if allowed {
            assert!(matches!(next, Next::Continue(_)));
        } else {
            assert!(matches!(next, Next::Stop));
            assert!(
                slots(&journal)
                    .iter()
                    .all(|slot| failed(slot, SummaryFailure::Unconfigured))
            );
            assert!(
                matches!(&slots(&journal)[0],Slot::Error(error) if error.detail.contains("not mounted"))
            );
        }
    }
}
