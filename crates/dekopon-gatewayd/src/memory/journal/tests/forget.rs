use super::*;
use dekopon_agent::memory_tools::Target;
use tools::{Durable, ForgetGrant};

const OTHER: &str = "reviewer/fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

fn forgetful<'a>(journal: &'a Journal, stem: &str) -> JournalMemoryTools<'a> {
    with_durable(journal, stem, Durable::Absent)
}

fn with_durable<'a>(journal: &'a Journal, stem: &str, durable: Durable) -> JournalMemoryTools<'a> {
    JournalMemoryTools::new(
        journal,
        stem.to_owned(),
        Admission {
            audience: Audience::Grant(grant()),
            horizon_ms: 0,
            sealed_at_ms: None,
        },
    )
    .with_forgetting(ForgetGrant {
        summaries: None,
        durable,
    })
}

fn listed(result: &str) -> Vec<u64> {
    result
        .lines()
        .filter_map(|line| line.strip_prefix("[memory #"))
        .map(|line| line.split(' ').next().unwrap().parse().unwrap())
        .collect()
}

// Ten records; #3 and #8 mention the deploy in their text, #5 only in a generated summary part.
fn ten_records(journal: &Journal, stem: &str) {
    let now = SystemTime::now();
    for index in 1..=10_u64 {
        let user = match index {
            3 => "The Friday DEPLOY goes ahead".to_owned(),
            8 => "roll back the deploy".to_owned(),
            other => format!("unrelated note {other}"),
        };
        let id = append_turn(
            journal,
            stem,
            now,
            &captured(&user, Some("ok")),
            Some(plan(2)),
        );
        if index == 5 {
            journal
                .write_slot(
                    stem,
                    slot(id, 1, Slot::Generated("decided to deploy on Friday".into())),
                )
                .unwrap();
        }
    }
}

fn recalled_users(journal: &Journal, stem: &str) -> Vec<String> {
    let snapshot = journal
        .recall(stem, &Audience::Grant(grant()), window(), SystemTime::now())
        .unwrap()
        .snapshot
        .unwrap();
    snapshot
        .records
        .iter()
        .map(|head| {
            String::from_utf8(
                records::record_text(&snapshot.file, head, Some((0, u64::MAX)))
                    .unwrap()
                    .selected,
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn a_search_lists_exactly_the_records_that_mention_a_term_in_text_or_summary() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    ten_records(&journal, STEM);
    let tools = forgetful(&journal, STEM);
    let result = tools.find(&["deploy".to_owned()]).unwrap();
    assert_eq!(listed(&result), [3, 5, 8], "{result}");
    assert!(result.contains("decided to deploy on Friday"), "{result}");
    assert_eq!(header_ids(&journal.path(STEM)).len(), 10);
}

#[test]
fn forgotten_records_leave_with_their_summaries_and_pins_and_stay_gone_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    ten_records(&journal, STEM);
    journal
        .write_pin(
            STEM,
            pin(RecordId(NonZeroU64::new(5).unwrap()), Some(Rung::Metadata)),
        )
        .unwrap();
    let tools = forgetful(&journal, STEM);
    listed(&tools.find(&["deploy".to_owned()]).unwrap());
    let result = tools.forget("the Friday deploy decision", &[3, 5]).unwrap();
    assert!(result.contains("#3") && result.contains("#5"), "{result}");
    assert!(
        result.contains("Slack and the trace keep their own copies"),
        "{result}"
    );
    assert!(!result.contains("Durable memory"), "{result}");
    let path = journal.path(STEM);
    let text = fs::read_to_string(&path).unwrap();
    assert!(!text.contains("Friday DEPLOY") && !text.contains("decided to deploy"));
    assert!(
        journal_lines(&path)
            .iter()
            .all(|line| line.get("p").is_none())
    );
    assert!(text.contains("roll back the deploy"));
    assert_eq!(header_ids(&path), (3..=10).collect::<Vec<_>>());
    drop(tools);
    drop(journal);
    let (journal, _boot) = Journal::boot(
        dir.path(),
        Limits::of_age(RETENTION),
        RETENTION,
        RETENTION,
        NonZeroUsize::new(64).unwrap(),
        SystemTime::now(),
    )
    .unwrap();
    let users = recalled_users(&journal, STEM);
    assert_eq!(users.len(), 8);
    assert!(users.iter().all(|text| !text.contains("Friday")));
    assert_eq!(
        users.iter().filter(|text| text.contains("deploy")).count(),
        1
    );
}

#[test]
fn an_id_this_turn_did_not_list_is_refused_and_another_pool_is_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    for user in ["deploy one", "unrelated", "deploy three"] {
        append_user(&journal, STEM, now, user);
    }
    ten_records(&journal, OTHER);
    let before = [STEM, OTHER].map(|stem| fs::read(journal.path(stem)).unwrap());
    let tools = forgetful(&journal, STEM);
    assert!(matches!(
        tools.forget("deploy", &[1]),
        Err(MemoryRefusal::NotListed { records }) if records == [1]
    ));
    assert_eq!(listed(&tools.find(&["deploy".to_owned()]).unwrap()), [1, 3]);
    assert!(matches!(
        tools.forget("deploy", &[1, 8, 2]),
        Err(MemoryRefusal::NotListed { records }) if records == [2, 8]
    ));
    assert_eq!(
        before,
        [STEM, OTHER].map(|stem| fs::read(journal.path(stem)).unwrap())
    );
    tools.forget("deploy", &[3]).unwrap();
    assert_eq!(fs::read(journal.path(OTHER)).unwrap(), before[1]);
    assert_eq!(header_ids(&journal.path(STEM)), [2, 3]);
    assert!(matches!(
        tools.forget("deploy", &[1]),
        Err(MemoryRefusal::NotListed { .. })
    ));
}

#[test]
fn a_pin_set_earlier_in_the_turn_follows_its_record_across_the_renumbering() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    for user in ["keep me", "deploy", "newest"] {
        append_user(&journal, STEM, now, user);
    }
    let tools = forgetful(&journal, STEM);
    tools.set_pin(Target::Record(1), "metadata").unwrap();
    tools.set_pin(Target::Record(2), "metadata").unwrap();
    tools.find(&["deploy".to_owned()]).unwrap();
    tools.forget("deploy", &[2]).unwrap();
    let pins = tools.into_pins();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].record, RecordId(NonZeroU64::new(2).unwrap()));
    assert!(
        journal
            .write_pin(STEM, pins.into_iter().next().unwrap())
            .unwrap()
    );
    assert_eq!(recalled_pins(&journal), [Some(Rung::Metadata), None]);
}

#[test]
fn a_forget_traces_its_count_and_ids_but_no_text() {
    use tracing_subscriber::prelude::*;
    #[derive(Clone, Default)]
    struct RecordIds(Arc<parking_lot::Mutex<Vec<Vec<String>>>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RecordIds {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            if let Some(array) = opentelemetry::Context::current()
                .get::<dekopon_telemetry::EventStringArray>()
                .filter(|array| array.name == "memory.record.ids")
            {
                self.0.lock().push(array.values.clone());
            }
        }
    }
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let ids = RecordIds::default();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .with(ids.clone())
        .set_default();
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    ten_records(&journal, STEM);
    let tools = with_durable(&journal, STEM, Durable::Present);
    tools.find(&["deploy".to_owned()]).unwrap();
    let result = tools.forget("the Friday deploy decision", &[3, 8]).unwrap();
    assert!(
        result.contains("Durable memory was not changed"),
        "{result}"
    );
    let events = capture.events_where(
        "dekopon_gatewayd::audit",
        &[("event", "gateway_memory_forgotten")],
    );
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("memory.records.forgotten"), Some("2"));
    assert_eq!(
        events[0].field("memory.forget.topic_bytes"),
        Some("the Friday deploy decision".len().to_string().as_str())
    );
    assert_eq!(*ids.0.lock(), [vec!["3".to_owned(), "8".to_owned()]]);
    let text = capture.text();
    for secret in ["Friday", "deploy", "DEPLOY"] {
        assert!(!text.contains(secret), "{secret} reached the trace");
    }
}
