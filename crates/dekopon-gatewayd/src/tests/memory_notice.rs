use super::*;
use crate::routes::BoundRoute;
use dekopon_broker_protocol::ChatTransportKind;
use tracing_subscriber::{Layer, layer::Context, prelude::*};

#[derive(Clone, Default)]
pub(super) struct Notices(pub(super) Arc<Mutex<Vec<Value>>>);

impl<S> Layer<S> for Notices
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_event(&self, event: &tracing::Event<'_>, context: Context<'_, S>) {
        #[derive(Default)]
        struct Fields(serde_json::Map<String, Value>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), json!(value));
            }
            fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
                self.0.insert(field.name().into(), json!(value));
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .insert(field.name().into(), json!(format!("{value:?}")));
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        if fields.0.get("event") != Some(&json!("gateway_memory_notice")) {
            return;
        }
        let native = opentelemetry::Context::current();
        let array = native
            .get::<dekopon_telemetry::EventStringArray>()
            .expect("native notice kinds");
        fields.0.insert(array.name.into(), json!(array.values));
        fields.0.insert(
            "span".into(),
            json!(context.event_span(event).unwrap().name()),
        );
        self.0.lock().push(Value::Object(fields.0));
    }
}

struct Fixture {
    _broker_dir: tempfile::TempDir,
    journal_dir: tempfile::TempDir,
    runner: Arc<SessionRunner>,
    models: Arc<ModelScript>,
    route: BoundRoute,
    inbound: InboundMessage,
    stem: String,
}

impl Fixture {
    async fn new(grants: &[&str]) -> Self {
        Self::with_listings(listings(2, grants)).await
    }

    async fn with_listings(responses: Vec<ResponseEnvelope>) -> Self {
        let directory = temporary();
        let journal_dir = temporary();
        let (broker, _observed) = stub_broker(directory.path(), responses).await;
        let models = ModelScript::new([answer("reply"), answer("next reply")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal_dir.path());
        let mut window = recall_window(RecallSource::Journal);
        window.limits = HistoryLimits {
            max_turns: 12,
            max_bytes: 65536,
        };
        let route = persistent_route(model_config(), window);
        let inbound = message("current question");
        let stem = ConversationKey::of(
            &route.agent,
            &route.transport,
            &inbound.conversation,
            Some(inbound.subject.name()),
        )
        .journal_stem();
        Self {
            _broker_dir: directory,
            journal_dir,
            runner,
            models,
            route,
            inbound,
            stem,
        }
    }

    fn append(&self, grants: &[&str], text: &str) {
        append_captured(
            self.runner.journal.as_ref().unwrap(),
            &self.stem,
            grants,
            &captured(text, Some("old answer")),
        );
    }

    async fn run(&self) {
        run_session(
            Arc::clone(&self.runner),
            self.route.clone(),
            self.inbound.clone(),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    fn head(&self, request: usize) -> String {
        let prompt = self.models.prompt(request);
        assert_eq!(prompt[1].0, "system");
        prompt[1].1.clone()
    }

    fn turn_notice(&self, request: usize) -> String {
        let prompt = self.models.prompt(request);
        let [.., (role, notice), (user, _)] = prompt.as_slice() else {
            panic!("a request with a system message before its user message");
        };
        assert_eq!((role.as_str(), user.as_str()), ("system", "user"));
        assert!(notice.starts_with("[gateway: memory]\n"));
        notice.clone()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_window_that_omits_older_records_tells_the_model_the_first_record_shown() {
    let notices = Notices::default();
    let subscriber = tracing_subscriber::registry().with(notices.clone());
    let _guard = tracing::subscriber::set_default(subscriber);
    let fixture = Fixture::new(&["cli-probe.upper"]).await;
    for _ in 0..26 {
        fixture.append(&["cli-probe.upper"], "old question");
    }
    fixture.run().await;
    assert_eq!(fixture.head(0), JOURNAL_FIDELITY_NOTICE);
    let notice = fixture.turn_notice(0);
    assert!(notice.contains("Turns before record 2 are not shown: maxTurns=12, maxBytes=65536"));
    assert!(notice.contains("read_memory_record"));
    assert!(notice.contains("Omitted window-fit: 13 records"));
    let events = notices.0.lock();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["span"], "gateway.session");
    assert_eq!(
        events[0]["memory.notice.kinds"],
        json!(["omitted", "window-omission", "fidelity"])
    );
    assert_eq!(events[0]["memory.record.first_shown"], json!(2_u64));
    assert_eq!(events[0]["memory.records.omitted"], json!(13_u64));
    assert_eq!(
        events[0]["memory.notice.bytes"],
        json!((JOURNAL_FIDELITY_NOTICE.len() + notice.len()) as u64)
    );
}

#[tokio::test]
async fn a_thread_reply_with_no_recalled_turns_tells_the_model_earlier_messages_are_missing() {
    let mut fixture = Fixture::new(&["chat.slack.history.read"]).await;
    fixture.inbound.transport_kind = ChatTransportKind::Slack;
    fixture.inbound.conversation.thread = Some("earlier-message".into());
    fixture.run().await;
    let notice = fixture.turn_notice(0);
    assert!(notice.contains("thread with earlier messages; none are in your memory"));
    assert!(!notice.contains("chat slack get"));
}

#[tokio::test]
async fn a_recall_that_ends_at_a_grant_change_says_so() {
    let fixture = Fixture::new(&["cli-probe.upper"]).await;
    fixture.append(&["other.grant"], "older grant");
    fixture.append(&["cli-probe.upper"], "current grant");
    fixture.run().await;
    assert!(
        fixture
            .turn_notice(0)
            .contains("different capability grant")
    );
}

pub(super) fn chat_listing(grant: &str, principal: &str) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability(grant)],
        vec!["chat".to_owned()],
        BTreeMap::new(),
        None,
        Some(principal.parse().unwrap()),
    )
}

#[tokio::test]
async fn a_revived_thread_records_the_granted_reader_on_both_turns() {
    for (kind, grant, command) in [
        (
            ChatTransportKind::Slack,
            "chat.slack.history.read",
            "chat slack get last 20",
        ),
        (
            ChatTransportKind::Discord,
            "chat.discord.history.read",
            "chat discord get last 20",
        ),
    ] {
        let mut fixture = Fixture::with_listings(vec![chat_listing(grant, "alice"); 2]).await;
        fixture.inbound.transport_kind = kind;
        fixture.inbound.conversation.thread = Some("100".into());
        fixture.inbound.message_id = MessageId::Native("101".into());
        fixture.run().await;
        fixture.inbound.message_id = MessageId::Native("102".into());
        fixture.inbound.text = "follow up".into();
        fixture.run().await;
        let hint = format!("If earlier messages matter, run `{command}`.\n");
        let first = fixture.turn_notice(0);
        let second = fixture.turn_notice(1);
        assert!(first.contains("none are in your memory"));
        assert!(second.contains("Some earlier messages"));
        assert!(!second.contains("none are in your memory"));
        assert_eq!(fixture.head(1), JOURNAL_FIDELITY_NOTICE);
        assert!(
            fixture
                .models
                .prompt(1)
                .iter()
                .any(|(role, text)| role == "assistant" && text == "reply")
        );
        let stem = ConversationKey::of(
            &fixture.route.agent,
            &fixture.route.transport,
            &fixture.inbound.conversation,
            Some(fixture.inbound.subject.name()),
        )
        .journal_stem();
        let records = journal_records(&fixture.journal_dir.path().join(format!("{stem}.jsonl")));
        assert_eq!(records.len(), 2);
        for (notice, (_, items)) in [first, second].iter().zip(records) {
            let kept = notice.strip_suffix(&hint).expect("live hint");
            assert!(!kept.contains("chat "));
            assert_eq!(items[0]["instruction"]["text"], json!(notice));
        }
    }
}

#[tokio::test]
async fn chat_access_without_the_matching_history_grant_keeps_the_gap_command_free() {
    for (kind, other) in [
        (ChatTransportKind::Slack, "chat.discord.history.read"),
        (ChatTransportKind::Discord, "chat.slack.history.read"),
        (ChatTransportKind::Slack, "chat.slack.asset.import"),
        (ChatTransportKind::Local, "chat.slack.history.read"),
    ] {
        let mut fixture = Fixture::with_listings(vec![chat_listing(other, "alice"); 2]).await;
        fixture.inbound.transport_kind = kind;
        fixture.inbound.conversation.thread = Some("100".into());
        for index in 0..2 {
            fixture.inbound.message_id = MessageId::Native((index + 101).to_string());
            fixture.run().await;
            let notice = fixture.turn_notice(index);
            assert!(notice.contains("earlier messages"));
            assert!(!notice.contains("chat "));
        }
    }
}

#[tokio::test]
async fn a_truncated_gap_notice_is_no_evidence_of_a_remembered_root() {
    let mut fixture =
        Fixture::with_listings(vec![chat_listing("chat.slack.history.read", "alice"); 2]).await;
    fixture
        .route
        .memory_knobs
        .as_mut()
        .unwrap()
        .capture_max_item_bytes = std::num::NonZeroU32::new(64).unwrap();
    fixture.inbound.transport_kind = ChatTransportKind::Slack;
    fixture.inbound.conversation.thread = Some("100".into());
    for id in ["101", "102"] {
        fixture.inbound.message_id = MessageId::Native(id.into());
        fixture.run().await;
    }
    let notice = fixture.turn_notice(1);
    assert!(notice.contains("Some earlier messages"));
    assert!(notice.contains("chat slack get last 20"));
}

#[tokio::test]
async fn an_inventory_on_revival_keeps_the_gap_for_the_next_turn() {
    let mut fixture =
        Fixture::with_listings(vec![chat_listing("chat.slack.history.read", "alice"); 2]).await;
    fixture.inbound.transport_kind = ChatTransportKind::Slack;
    fixture.inbound.conversation.thread = Some("100".into());
    fixture.inbound.assets = vec![pending("data.txt", "text/plain", 8)];
    fixture.run().await;
    fixture.inbound.message_id = MessageId::Native("102".into());
    fixture.inbound.assets.clear();
    fixture.run().await;
    assert!(fixture.turn_notice(1).contains("chat slack get last 20"));
}

#[tokio::test]
async fn remembering_the_thread_root_suppresses_the_hint_until_it_leaves_the_window() {
    for recall in [RecallSource::Journal, RecallSource::None] {
        let mut fixture =
            Fixture::with_listings(vec![chat_listing("chat.slack.history.read", "alice"); 4]).await;
        fixture
            .models
            .turns
            .lock()
            .extend([Ok(answer("third")), Ok(answer("fourth"))]);
        fixture.inbound.transport_kind = ChatTransportKind::Slack;
        fixture.inbound.conversation.thread = Some("100".into());
        let mut window = recall_window(recall);
        window.limits.max_turns = 1;
        fixture.route.memory = MemoryPolicy::Persistent(window);
        for index in 0..4 {
            fixture.inbound.text = format!("question {index}");
            fixture.inbound.message_id = MessageId::Native((100 + index).to_string());
            fixture.run().await;
            let prompt = fixture.models.prompt(index);
            let hinted = prompt
                .iter()
                .any(|(role, text)| role == "system" && text.contains("chat slack get last 20"));
            let has_root = prompt
                .iter()
                .any(|(role, text)| role == "user" && text.contains("question 0"));
            if index <= 1 {
                assert!(has_root);
            } else if index == 3 {
                assert!(!has_root);
            }
            assert_ne!(hinted, has_root, "{prompt:?}");
        }
    }
}

#[tokio::test]
async fn a_whole_window_carries_no_omission_fact() {
    let fixture = Fixture::new(&["cli-probe.upper"]).await;
    fixture.append(&["cli-probe.upper"], "whole conversation");
    fixture.run().await;
    let head = fixture.head(0);
    assert_eq!(head, JOURNAL_FIDELITY_NOTICE);
    assert!(head.len() <= 1024);
    assert_eq!(
        fixture
            .models
            .prompt(0)
            .iter()
            .filter(|(_, text)| text.starts_with("[gateway: memory]"))
            .count(),
        1
    );
}

#[tokio::test]
async fn a_corrupt_recall_tells_the_model_even_when_projection_finds_no_file() {
    let fixture = Fixture::new(&["cli-probe.upper"]).await;
    let path = fixture
        .journal_dir
        .path()
        .join(format!("{}.jsonl", fixture.stem));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "broken\n").unwrap();
    fixture.run().await;
    assert!(
        fixture
            .turn_notice(0)
            .contains("Memory recall or projection failed this turn (corrupt)")
    );
}

#[tokio::test]
async fn a_thread_starter_with_no_history_gets_only_the_replay_note() {
    let mut fixture = Fixture::new(&["cli-probe.upper"]).await;
    fixture.inbound.message_id = MessageId::Native("thread-start".into());
    fixture.inbound.conversation.thread = Some("thread-start".into());
    fixture.run().await;
    assert_eq!(fixture.head(0), JOURNAL_FIDELITY_NOTICE);
    assert_eq!(
        fixture
            .models
            .prompt(0)
            .iter()
            .filter(|(_, text)| text.starts_with("[gateway: memory]"))
            .count(),
        1
    );
}

#[tokio::test]
async fn records_dropped_to_fit_the_byte_window_are_named_in_the_request() {
    let mut fixture = Fixture::new(&["cli-probe.upper"]).await;
    fixture.route.memory = MemoryPolicy::Persistent(MemoryWindow {
        limits: HistoryLimits {
            max_turns: 12,
            max_bytes: 400,
        },
        ..recall_window(RecallSource::Journal)
    });
    fixture.append(&["cli-probe.upper"], &"older".repeat(50));
    fixture.append(&["cli-probe.upper"], &"newer".repeat(50));
    fixture.run().await;
    assert!(fixture.turn_notice(0).contains("Omitted window-fit: 1"));
}

#[tokio::test]
async fn a_bash_turn_followed_by_resident_replay_reports_that_bash_is_not_kept() {
    let mut fixture = Fixture::new(&["cli-probe.upper"]).await;
    *fixture.models.turns.lock() = VecDeque::from([
        Ok(script_call("printf resident-bash-sentinel")),
        Ok(answer("after bash")),
        Ok(answer("next reply")),
    ]);
    fixture.route.memory = MemoryPolicy::Persistent(recall_window(RecallSource::None));
    fixture.run().await;
    assert!(
        fixture
            .models
            .prompt(1)
            .iter()
            .any(|(role, text)| role == "tool" && text.contains("resident-bash-sentinel"))
    );
    fixture.run().await;
    assert_eq!(fixture.head(2), FIDELITY_NOTICE);
    assert!(
        !fixture
            .models
            .prompt(2)
            .iter()
            .any(|(_, text)| text.contains("resident-bash-sentinel"))
    );
}

#[tokio::test]
async fn platform_recall_reports_conversation_only_fidelity() {
    let mut fixture = Fixture::new(&["cli-probe.upper"]).await;
    fixture.route.memory = MemoryPolicy::Persistent(recall_window(RecallSource::Platform));
    let driver = HistoryDriver::new(Ok(vec![
        past("0000000001", "U1", SUBJECT, "older question"),
        bot_past("0000000002", "older reply"),
    ]));
    run_session(
        Arc::clone(&fixture.runner),
        fixture.route.clone(),
        fixture.inbound.clone(),
        driver as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(fixture.head(0), FIDELITY_NOTICE);
}

#[tokio::test]
async fn platform_recall_suppresses_the_reader_only_when_it_includes_the_root() {
    for id in ["100", "101"] {
        let mut fixture =
            Fixture::with_listings(vec![chat_listing("chat.discord.history.read", "alice")]).await;
        fixture.inbound.transport_kind = ChatTransportKind::Discord;
        fixture.inbound.conversation.thread = Some("100".into());
        fixture.inbound.message_id = MessageId::Native("103".into());
        fixture.route.memory = MemoryPolicy::Persistent(recall_window(RecallSource::Platform));
        let driver = HistoryDriver::new(Ok(vec![
            past(id, "U1", SUBJECT, "earlier question"),
            bot_past("102", "earlier answer"),
        ]));
        run_session(fixture.runner, fixture.route, fixture.inbound, driver).await;
        let prompt = fixture.models.prompt(0);
        assert!(prompt.iter().any(|(_, text)| text == "earlier answer"));
        let hinted = prompt
            .iter()
            .any(|(role, text)| role == "system" && text.contains("chat discord get last 20"));
        assert_eq!(hinted, id != "100", "{prompt:?}");
    }
}
