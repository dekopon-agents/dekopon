use super::{
    help::fs_component,
    participants::{shared_route, speaker},
    slack_room_journal::{RoomDriver, room_message, room_route},
    *,
};
use crate::routes::BoundRoute;
use dekopon_agent::session_trace_parent;
use std::os::{fd::AsFd as _, unix::fs::FileExt as _};

const NOTICE: &str = "[gateway: this conversation's workspace was emptied at ";
const PERMIT_ALL: &str = r#"@id("all") permit(principal, action, resource);"#;

struct Live {
    broker: ResolvedBroker,
    task: tokio::task::JoinHandle<()>,
    stop: tokio::sync::oneshot::Sender<()>,
}

impl Live {
    async fn start(root: &Path, policy: &str) -> Self {
        let component = root.join("fs.wasm");
        write_source(&component, fs_component());
        let mut storage = json!(dekopon_storage_host::StorageLimits::default());
        storage["rootPath"] = json!(root.join("storage"));
        storage["fs"]["reclaimBudgetBytes"] = json!(5);
        let workspace = |access: &str, isolation: &str| {
            json!({"constraints":{"storage":{"interface":"workspace","access":access,
                "scope":"shared-conversation","isolation":isolation}}})
        };
        let config = json!({
            "providers": [component],
            "principals": {
                "alice":{"subjects":["drn:slack:user:t0123abc:u9xyz"]},
                "bob":{"subjects":["drn:slack:user:t0123abc:u8xyz"]},
                "carol":{"subjects":["drn:slack:user:t0123abc:u7xyz"]},
                "space":{"subjects":["drn:slack:channel:t0123abc:c0123abc"]}
            },
            "storage": storage,
            "capabilities":{"fs":{"constraints":{"timeoutMs":30000},
                "capabilities":{"fs.read":workspace("read-only", "shared"),
                    "fs.write":workspace("read-write", "provider")}}}
        });
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (broker, task) = start_chat_broker(root, policy, config, stopped).await;
        Self { broker, task, stop }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap();
    }
}

async fn save(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    name: &str,
    patch: &[u8],
) {
    let leg = crate::session::connect(runner, route, message)
        .await
        .unwrap();
    let claim = leg.attestation().unwrap().clone();
    drop(leg);
    let file = tempfile::tempfile().unwrap();
    file.write_all_at(patch, 0).unwrap();
    runner
        .broker
        .leg_client()
        .unwrap()
        .spool_output(
            claim,
            session_trace_parent(),
            name.into(),
            file.as_fd(),
            patch.len() as u64,
        )
        .await
        .unwrap();
}

fn minute(at: SystemTime) -> String {
    let at = time::OffsetDateTime::from(at);
    format!("{} {:02}:{:02}Z", at.date(), at.hour(), at.minute())
}

fn notices(models: &ModelScript, request: usize) -> Vec<String> {
    models
        .prompt(request)
        .iter()
        .flat_map(|(_, text)| text.lines())
        .filter(|line| line.contains(NOTICE))
        .map(str::to_owned)
        .collect()
}

fn dm(id: &str, turn: usize, text: &str) -> InboundMessage {
    let mut message = speaker(9, text);
    message.conversation.kind = ConversationKind::DirectMessage;
    message.conversation.id = id.into();
    message.conversation.thread = None;
    message.message_id = MessageId::Native(format!("1700000000.{turn:06}"));
    message.reply = ReplyTarget::Slack {
        channel: id.into(),
        thread_ts: None,
    };
    message
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Memory {
    Journal,
    JournalAcrossRestarts,
    Resident,
}

async fn check_return(memory: Memory) {
    let directory = temporary();
    let journal = temporary();
    let root = directory.path().canonicalize().unwrap();
    let mut live = Live::start(&root, PERMIT_ALL).await;
    let models = ModelScript::new((0..6).map(|turn| answer(&format!("answer {turn}"))));
    let start = |broker: &ResolvedBroker| match memory {
        Memory::Journal | Memory::JournalAcrossRestarts => journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal.path(),
        ),
        Memory::Resident => runner(broker.clone(), Arc::clone(&models), 1),
    };
    let mut runner = start(&live.broker);
    let route = shared_route();
    let run = |runner: &Arc<SessionRunner>, message| {
        run_settled(
            Arc::clone(runner),
            route.clone(),
            message,
            Arc::new(RecordingDriver::default()),
        )
    };

    let first = dm("d1", 1, "Start the patch");
    let quiet = dm("d2", 2, "Just talk");
    let other = dm("d3", 3, "First words here");
    run(&runner, first.clone()).await;
    run(&runner, quiet).await;
    save(&runner, &route, &first, "patch", b"+line").await;
    let before = SystemTime::now();
    save(&runner, &route, &other, "patch", b"+1234").await;
    let after = SystemTime::now();
    if memory == Memory::JournalAcrossRestarts {
        live.stop().await;
        live = Live::start(&root, PERMIT_ALL).await;
        runner = start(&live.broker);
    }

    run(&runner, dm("d1", 4, "Carry on")).await;
    let [told] = notices(&models, 2).try_into().unwrap();
    let text = |at| {
        format!(
            "{NOTICE}{}. Files and checkouts from before then are gone, unpushed changes included. The workspace works and is empty.]",
            minute(at)
        )
    };
    assert!([text(before), text(after)].contains(&told), "{told}");
    let prompt = models.prompt(2);
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "user" && text.contains("Start the patch"))
    );
    let (role, asked) = prompt.last().unwrap();
    assert_eq!(role, "user");
    assert!(asked.contains("Carry on") && asked.contains(NOTICE));

    save(&runner, &route, &first, "patch", b"+more").await;
    run(&runner, dm("d1", 5, "And again")).await;
    let prompt = models.prompt(3);
    assert!(!prompt.last().unwrap().1.contains(NOTICE), "{memory:?}");
    run(&runner, dm("d2", 6, "Still talking")).await;
    run(&runner, dm("d3", 7, "First words here")).await;
    for request in [0, 1, 4, 5] {
        assert_eq!(notices(&models, request), [""; 0], "{memory:?} {request}");
    }
    live.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_returning_agent_is_told_once_when_its_workspace_was_emptied() {
    tokio::join!(
        check_return(Memory::Journal),
        check_return(Memory::JournalAcrossRestarts),
        check_return(Memory::Resident)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_room_tells_only_a_speaker_whose_grant_covers_the_emptied_workspace() {
    const ROOT: &str = "1700000000.000001";
    let policy = |alice: &str| {
        format!(
            r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
            @id("alice") permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"{alice}", resource);
            @id("bob") permit(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"fs.write", resource);"#
        )
    };
    let directory = temporary();
    let journal = temporary();
    let root = directory.path().canonicalize().unwrap();
    let mut live = Live::start(&root, &policy("fs.read")).await;
    let models = ModelScript::scripted([
        Some(answer("started")),
        Some(answer("revoked")),
        Some(answer("isolated")),
        None,
        Some(answer("told")),
        Some(answer("done")),
        Some(answer("isolated again")),
    ]);
    let start = |live: &Live| {
        journaled_runner(
            live.broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal.path(),
        )
    };
    let mut runner = start(&live);
    let mut route = room_route();
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.level = crate::config::MemoryLevel::Thread;
    }
    let said = |user: &str, turn: usize| {
        let mut message = room_message(user, &format!("1700000000.{turn:06}"), ROOT, "Carry on");
        if turn == 5 {
            message.assets = vec![pending("shared.txt", "text/plain", 8)];
        } else {
            message.assets.clear();
        }
        message
    };
    let run = |runner: &Arc<SessionRunner>, message| {
        run_settled(
            Arc::clone(runner),
            route.clone(),
            message,
            Arc::new(RoomDriver::default()),
        )
    };
    let first = said("u9xyz", 1);
    let mut elsewhere = first.clone();
    elsewhere.conversation.id = "gother".into();
    run(&runner, first.clone()).await;
    save(&runner, &route, &first, "patch", b"+line").await;
    save(&runner, &route, &elsewhere, "patch", b"+1234").await;

    for (alice, turns) in [
        ("fs.write", &["u9xyz"][..]),
        (
            "fs.read",
            &["u8xyz", "u9xyz", "u9xyz", "u9xyz", "u8xyz"][..],
        ),
    ] {
        live.stop().await;
        live = Live::start(&root, &policy(alice)).await;
        runner = start(&live);
        for user in turns {
            let turn = models.requests() + 1;
            run(&runner, said(user, turn)).await;
            assert_eq!(models.requests(), turn);
        }
    }
    let told: Vec<_> = (0..7)
        .map(|request| notices(&models, request).len())
        .collect();
    assert_eq!(told, [0, 0, 0, 1, 1, 0, 0]);
    assert!(models.prompt(6).iter().any(|(role, text)| {
        role == "user"
            && text.contains("authenticated participant: alice")
            && text.contains("shared.txt")
            && text.contains("attached to this message")
    }));
    live.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mapped_channel_never_replays_the_notice_to_a_speaker_whose_grant_does_not_cover_it() {
    let policy = r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("alice") permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"fs.read", resource);
        @id("bob") permit(principal == Dekopon::Principal::"bob", action == Dekopon::Action::"fs.write", resource);
        @id("carol") permit(principal == Dekopon::Principal::"carol", action, resource);
        @id("space") permit(principal == Dekopon::Principal::"space", action, resource);"#;
    let check = async |memory: Memory| {
        let directory = temporary();
        let journal = temporary();
        let root = directory.path().canonicalize().unwrap();
        let live = Live::start(&root, policy).await;
        let models = ModelScript::scripted([
            Some(answer("started")),
            None,
            Some(answer("alice told")),
            Some(answer("bob answered")),
            Some(answer("carol told")),
            Some(answer("alice again")),
        ]);
        let runner = match memory {
            Memory::Journal | Memory::JournalAcrossRestarts => journaled_runner(
                live.broker.clone(),
                Arc::new(Arc::clone(&models)),
                journal.path(),
            ),
            Memory::Resident => runner(live.broker.clone(), Arc::clone(&models), 1),
        };
        let route = shared_route();
        let said = |user: usize, turn: usize| {
            let mut message = speaker(user, &format!("question {turn}"));
            message.message_id = MessageId::Native(format!("1700000000.{turn:06}"));
            message
        };
        let mut elsewhere = said(9, 1);
        elsewhere.conversation.id = "c0other".into();
        for (turn, user) in [9, 9, 9, 8, 7, 9].into_iter().enumerate() {
            let message = said(user, turn + 2);
            run_settled(
                Arc::clone(&runner),
                route.clone(),
                message.clone(),
                Arc::new(RecordingDriver::default()),
            )
            .await;
            assert_eq!(models.requests(), turn + 1, "{memory:?}");
            if turn == 0 {
                save(&runner, &route, &message, "patch", b"+line").await;
                save(&runner, &route, &elsewhere, "patch", b"+1234").await;
            }
        }
        let told: Vec<_> = (0..6)
            .map(|request| notices(&models, request).len())
            .collect();
        assert_eq!(told, [0, 1, 1, 0, 1, 0], "{memory:?}");
        assert!(
            models
                .prompt(3)
                .iter()
                .any(|(_, text)| text == "alice told"),
            "{memory:?}"
        );
        live.stop().await;
    };
    tokio::join!(check(Memory::Journal), check(Memory::Resident));
}
