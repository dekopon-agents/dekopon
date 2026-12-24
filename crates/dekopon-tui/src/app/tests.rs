use dekopon_protocol::{Agent, AgentKind, AgentSpec, ApiVersion, ObjectMeta};

use super::{App, Mode, Pane, ShellEntry};

fn agent(name: &str) -> Agent {
    Agent {
        api_version: ApiVersion::V1Alpha1,
        kind: AgentKind::Agent,
        metadata: ObjectMeta::named(name),
        spec: AgentSpec {
            description: "a fixture".to_owned(),
            enabled: true,
            instructions: None,
            skills: Vec::new(),
            open_skills: Vec::new(),
            model_class: None,
            instructions_file: None,
        },
        status: Default::default(),
    }
}

fn console() -> App {
    App::new(
        vec![agent("ville-github"), agent("snooper")],
        "drn:slack:user:t0123abc:u9xyz".to_owned(),
        "/run/dekopon/broker.sock".to_owned(),
    )
}

#[test]
fn pane_cycling_is_a_closed_ring_in_both_directions() {
    for pane in Pane::ORDER {
        assert_eq!(pane.next().previous(), pane);
        assert_eq!(pane.previous().next(), pane);
        assert!(!pane.title().is_empty());
    }
}

#[test]
fn selection_saturates_rather_than_wrapping() {
    let mut app = console();
    app.move_selection(-1);
    assert_eq!(app.selected_agent, 0, "already at the top");
    app.move_selection(50);
    assert_eq!(app.selected_agent, 1, "stops at the last row");
    assert_eq!(
        app.highlighted_id().map(|id| id.to_string()),
        Some("snooper".to_owned())
    );
}

#[test]
fn selection_on_an_empty_catalog_does_nothing() {
    let mut app = App::new(Vec::new(), "drn:tel:number::1".to_owned(), String::new());
    app.move_selection(3);
    assert_eq!(app.selected_agent, 0);
    assert!(app.highlighted().is_none());
}

#[test]
fn stopping_never_claims_a_sent_call_was_undone() {
    let mut app = console();
    assert!(!app.request_stop(), "nothing to stop when idle");

    app.busy = true;
    assert!(app.request_stop());

    let text = app.notice.expect("a stop says what it did").text;
    assert!(text.contains("still complete"), "got: {text}");
    assert!(
        !text.contains("cancelled") && !text.contains("undone"),
        "cancellation is not rollback and must not read like it: {text}"
    );
}

#[test]
fn shell_entries_accumulate_in_order() {
    let mut app = console();
    app.start_shell("cap --list".to_owned());
    assert_eq!(app.shell_history[0].exit_code, None);
    app.finish_shell(ShellEntry {
        input: "cap --list".to_owned(),
        output: "gh.issue.list".to_owned(),
        exit_code: Some(0),
        truncated: false,
    });
    app.start_shell("nope".to_owned());
    app.fail_shell(crate::ErrorReport::from_message(
        "run shell command",
        "command not found",
    ));

    assert_eq!(app.shell_history.len(), 2);
    assert_eq!(app.shell_history[1].exit_code, Some(1));
    assert_eq!(app.shell_history[0].input, "cap --list");
}

#[test]
fn modes_default_to_browsing() {
    assert_eq!(Mode::default(), Mode::Browsing);
    assert_eq!(Pane::default(), Pane::Agents);
    assert_eq!(Pane::ORDER, [Pane::Agents, Pane::Shell, Pane::Detail]);
}
