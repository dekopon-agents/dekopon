use std::path::PathBuf;

use dekopon_broker_protocol::FrameLimits;
use dekopon_model_auth::chatgpt;
use dekopon_shell::CapabilityInvoker as _;
use serde_json::json;

use super::{
    CONSOLE_AUTH_FILE_NAME, NoDirect, SessionError, SmokeIdentity, StopFlag,
    guard_shared_credential, resolve_console_credential, smoke_claim,
};

#[test]
fn synthetic_records_have_live_traces_and_process_scoped_identity() {
    let first_parent = dekopon_agent::session_trace_parent();
    let second_parent = dekopon_agent::session_trace_parent();
    let third_parent = dekopon_agent::session_trace_parent();
    let process_a = SmokeIdentity::new(first_parent.trace_id());
    let process_b = SmokeIdentity::new(third_parent.trace_id());
    let first = process_a.turn(first_parent, "first".into());
    let second = process_a.turn(second_parent, "second".into());
    let other = process_b.turn(third_parent, "other".into());
    assert_eq!(first.trace_parent, first_parent);
    assert_eq!(second.trace_parent, second_parent);
    assert_eq!(other.trace_parent, third_parent);
    assert_ne!(
        first.trace_parent.trace_id(),
        second.trace_parent.trace_id()
    );
    assert_ne!(
        second.trace_parent.trace_id(),
        other.trace_parent.trace_id()
    );
    assert_ne!(first.id, second.id);
    assert_ne!(first.id, other.id);
    let nonce = |turn: &dekopon_broker_protocol::DeliveredTurnRequest| match &turn.delivery {
        dekopon_broker_protocol::DeliveryIdentity::Local { boot_nonce, .. } => boot_nonce.clone(),
        dekopon_broker_protocol::DeliveryIdentity::Fauxlack { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Slack { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Discord { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Telegram { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Whatsapp { .. }
        | dekopon_broker_protocol::DeliveryIdentity::Github { .. } => {
            panic!("record must use Local")
        }
    };
    assert_eq!(nonce(&first), nonce(&second));
    assert_ne!(nonce(&first), nonce(&other));
}

#[test]
fn smoke_claim_is_exact_reserved_literal() {
    assert_eq!(
        serde_json::to_value(smoke_claim()).unwrap(),
        json!({
            "transport": "console-smoke", "kind": "local",
            "conversation": { "kind": "directMessage", "id": "console-smoke" },
            "trigger": "message"
        })
    );
}

#[test]
fn an_explicit_path_is_honoured_wherever_it_points() {
    // Including at the shared file: an explicit path is the deliberate, typed act this CLI already
    // uses for every other credential decision.
    let shared = PathBuf::from("/config/dekopon/chatgpt-auth.json");
    assert_eq!(
        resolve_console_credential(Some(&shared)).expect("explicit paths are honoured"),
        shared
    );
}

#[test]
fn console_and_shared_resolution_differ_only_in_the_leaf() {
    // Pinned against the model crate's own answer rather than a copied literal, so the two cannot
    // drift into resolving to different directories.
    let console = chatgpt::resolve_auth_path_named(None, CONSOLE_AUTH_FILE_NAME);
    let shared = chatgpt::resolve_auth_path_named(None, chatgpt::DEFAULT_AUTH_FILE_NAME);
    let (Ok(console), Ok(shared)) = (console, shared) else {
        // No HOME, XDG_CONFIG_HOME, or APPDATA in this environment; there is nothing to compare.
        return;
    };
    if std::env::var_os("DEKOPON_CHATGPT_AUTH_FILE").is_some() {
        assert_eq!(console, shared, "the environment tier is verbatim for both");
        return;
    }
    assert_eq!(console.parent(), shared.parent());
    assert_eq!(
        console.file_name().and_then(std::ffi::OsStr::to_str),
        Some(CONSOLE_AUTH_FILE_NAME)
    );
    assert_ne!(console, shared);
}

#[test]
fn discovery_landing_on_the_shared_file_is_refused_by_name() {
    // The environment tier returns its value verbatim for any file name, so an exported
    // DEKOPON_CHATGPT_AUTH_FILE is the one way discovery reaches the gateway's credential.
    let shared = PathBuf::from("/config/dekopon/chatgpt-auth.json");
    let refused = guard_shared_credential(shared.clone(), &shared, false);

    let Err(SessionError::SharedCredential { path }) = refused else {
        panic!("discovery onto the shared credential must be refused: {refused:?}");
    };
    assert_eq!(path, shared);

    let message = SessionError::SharedCredential {
        path: shared.clone(),
    }
    .to_string();
    assert!(
        message.contains(&shared.display().to_string()),
        "the refusal must name the path an operator will go and look at: {message}"
    );
    assert!(
        message.contains("--auth-file"),
        "the refusal must name the way out it accepts: {message}"
    );
    assert!(
        message.contains("rotates"),
        "the refusal must say why, or it reads as arbitrary: {message}"
    );
}

#[test]
fn an_explicit_path_defeats_the_guard_deliberately() {
    let shared = PathBuf::from("/config/dekopon/chatgpt-auth.json");
    assert_eq!(
        guard_shared_credential(shared.clone(), &shared, true).expect("explicit is deliberate"),
        shared
    );
}

#[test]
fn a_distinct_console_path_passes_the_guard() {
    let console = PathBuf::from("/config/dekopon/chatgpt-auth.console.json");
    let shared = PathBuf::from("/config/dekopon/chatgpt-auth.json");
    assert_eq!(
        guard_shared_credential(console.clone(), &shared, false).expect("distinct files are fine"),
        console
    );
}

#[test]
fn the_empty_local_leg_claims_nothing() {
    // Every claim it could make would be a claim the broker never authorized, so it makes none and
    // dispatch falls through to the leg that has authority.
    let direct = NoDirect;
    assert!(direct.granted().is_empty());
    assert!(direct.command_words().is_empty());
    assert!(!direct.is_granted("gh.issue.list"));
    assert!(!direct.has_command_word("gh"));
    assert!(direct.describe("gh.issue.list").is_none());
    assert!(matches!(
        direct.invoke(
            dekopon_shell::CommandProposal::new("gh.issue.list", json!({}), None),
            sink(),
            &dekopon_process::TreeContext::new(
                dekopon_process::Limits::default(),
                dekopon_process::CallBudget::new(4),
                dekopon_test_support::shell_threads()
            )
        ),
        dekopon_shell::CapabilityCallResult::NotFound
    ));
    let drn = dekopon_core::SecretUseProposal::HttpBearer {
        secret: "drn:secret:api/token".parse().unwrap(),
    };
    assert!(matches!(
        direct.invoke(
            dekopon_shell::CommandProposal::new("gh.issue.list", json!({}), Some(drn)),
            sink(),
            &dekopon_process::TreeContext::new(
                dekopon_process::Limits::default(),
                dekopon_process::CallBudget::new(4),
                dekopon_test_support::shell_threads()
            )
        ),
        dekopon_shell::CapabilityCallResult::Denied { .. }
    ));
}

fn sink() -> dekopon_shell::Streams {
    dekopon_shell::Streams {
        stdin: None,
        stdout: tempfile::tempfile().unwrap().into(),
    }
}

#[test]
fn the_stop_flag_latches_and_resets() {
    use dekopon_agent::prompt::CancellationProbe as _;

    let stop = StopFlag::default();
    assert!(!stop.is_cancelled());
    let (broker_handle, signal) = dekopon_process::CancelSignal::pair();
    stop.bind_broker(broker_handle);
    stop.request();
    assert!(
        signal.is_cancelled(),
        "Stop must reach the broker command leg"
    );
    assert!(
        stop.is_cancelled(),
        "a requested stop must be visible to the loop"
    );
    assert!(stop.clone().is_cancelled(), "clones share one flag");
    stop.reset();
    assert!(!stop.is_cancelled(), "the next session starts uncancelled");
}

#[test]
fn an_unresolved_socket_names_both_ways_out() {
    assert!(
        SessionError::SocketUnresolved
            .to_string()
            .contains("pass --socket or set DEKOPON_BROKER_SOCKET")
    );
}

#[tokio::test]
async fn a_stopped_broker_is_refused_by_the_exact_path_that_was_tried() {
    // The whole point of probing at startup: without it this failure would arrive on the first hop,
    // after the console had taken the screen, as a refusal naming nothing an operator can act on.
    let directory = tempfile::tempdir().expect("temporary directory");
    let absent = directory.path().join("broker.sock");
    let mut options = super::ConsoleOptions::new(
        "drn:slack:user:t0123abc:u9xyz"
            .parse()
            .expect("valid subject fixture"),
        "test-model".to_owned(),
        dekopon_test_support::shell_threads(),
    );
    options.socket = Some(absent.clone());

    let refused = super::connect(&options).await;
    let Err(error @ SessionError::NoBroker { .. }) = refused else {
        panic!("an absent socket must be refused: {refused:?}");
    };
    let SessionError::NoBroker { path, tier, .. } = &error else {
        unreachable!("matched above")
    };
    assert_eq!(
        path, &absent,
        "the refusal must name the path it tried, not a candidate it might have tried"
    );
    assert_eq!(*tier, "explicit");

    let message = error.to_string();
    assert!(message.contains("no broker found at"), "got: {message}");
    assert!(
        message.contains(&absent.display().to_string()),
        "got: {message}"
    );
    assert!(message.contains("explicit"), "got: {message}");

    // And the reason the probe has to exist at all: constructing a client against that same absent
    // path succeeds, because `BrokerClient::new` validates a path's ownership and mode rather than
    // connecting. Without one exchange, "no broker" would surface on the first hop instead.
    assert!(
        dekopon_broker_protocol::BrokerClient::new(&absent, 0, FrameLimits::default()).is_ok(),
        "if constructing a client ever starts probing, this test's premise is stale"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_scoped_console_with_workspace_tools_sees_the_workspace_warning() {
    use dekopon_broker_protocol::{BrokerClient, ResponseEnvelope};
    use dekopon_model::{
        TurnEvent,
        error::InferenceError,
        model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool},
    };
    use dekopon_test_support::BrokerFixture;
    use std::{ops::ControlFlow, os::unix::fs::PermissionsExt as _, sync::Arc};

    struct Model {
        workspace: bool,
    }
    impl ChatModel for Model {
        fn complete(
            &self,
            messages: &[ModelMessage],
            _: &[ModelTool],
            _: &CompletionOptions,
            _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            let system = messages
                .iter()
                .filter_map(|message| match message {
                    ModelMessage::System { content } => Some(content.as_str()),
                    ModelMessage::User { .. }
                    | ModelMessage::Assistant { .. }
                    | ModelMessage::ToolResults { .. }
                    | ModelMessage::Journal { .. } => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(system.contains("authored instructions"));
            assert_eq!(
                system.matches("including unpushed changes").count(),
                usize::from(self.workspace)
            );
            Ok(AssistantTurn::new(Some("done".into()), Vec::new(), None))
        }
    }
    let directory = tempfile::tempdir().unwrap();
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let grant = serde_json::from_value(json!({
        "provider":"fs", "capability":{"id":"fs.read","description":"read",
        "effect":"read-only", "risk":"Low", "inputSchema":{"type":"object"}}
    }))
    .unwrap();
    let fixture = BrokerFixture::answering(
        directory.path(),
        [
            ResponseEnvelope::capabilities(vec![grant], vec!["fs".into()], Default::default()),
            ResponseEnvelope::capabilities(Vec::new(), Vec::new(), Default::default()),
        ],
    );
    let options = super::ConsoleOptions::new(
        "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
        "model".into(),
        dekopon_test_support::shell_threads(),
    );
    let client = BrokerClient::new(
        fixture.socket(),
        rustix::process::geteuid().as_raw(),
        FrameLimits::default(),
    )
    .unwrap();
    for workspace in [true, false] {
        let leg = super::open_agent(
            client.clone(),
            options.subject.clone(),
            "reviewer".parse().unwrap(),
            Some(smoke_claim()),
        )
        .await
        .unwrap();
        let agent =
            serde_json::from_value(json!({"apiVersion":"dekopon.dev/v1alpha1", "kind":"Agent",
            "metadata":{"name":"reviewer"}, "spec":{"description":"agent", "enabled":true}}))
            .unwrap();
        let (events, _receiver) = super::session_channel();
        let progress = Arc::new(crate::record::RecordingProgress::new(events.clone()));
        let history = super::run_turn(
            leg,
            Arc::new(Model { workspace }),
            "hello".into(),
            Some("authored instructions".into()),
            agent,
            options.clone(),
            super::History::new(options.history_limits),
            Default::default(),
            progress,
            events,
        )
        .await
        .unwrap();
        assert_eq!(history.len(), 1);
    }
}
