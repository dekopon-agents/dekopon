use super::*;
use dekopon_provider_sdk::{
    CommandRunOutcome, command, manifest,
    provider::{self, HttpError, NativeStdio, Port, Response, StreamedRequest, StreamedResponse},
};
use serde_json::json;

const SPAWN: &str = "gateway-control.agent.spawn";

fn propose(args: &[&str], piped: bool) -> CommandRunOutcome {
    command::<Control>(
        &args.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
        piped,
    )
}

#[test]
fn only_spawn_accepts_piped_text_and_proposes_a_write_without_a_secret() {
    let capability = manifest::<Control>()
        .unwrap()
        .capabilities
        .into_iter()
        .find(|item| item.id.as_str() == SPAWN)
        .unwrap();
    assert_eq!(capability.effect, EffectKind::ExternalWrite);
    for piped in [false, true] {
        assert_eq!(
            propose(
                &["agent", "spawn", "--model", "review-1.2_a", "check this"],
                piped
            ),
            CommandRunOutcome::Proposed {
                capability: capability.id.clone(),
                input: json!({"model": "review-1.2_a", "task": "check this"}),
                secret_use: None,
            }
        );
    }
    for args in [
        &["agent", "inspect"][..],
        &["settings", "show"],
        &["settings", "patch", "--json", "{}"],
    ] {
        assert!(matches!(
            propose(args, true),
            CommandRunOutcome::Failed { .. }
        ));
        assert!(matches!(
            propose(args, false),
            CommandRunOutcome::Proposed { .. }
        ));
    }
}

#[test]
fn spawn_requires_a_task_and_one_literal_model_segment_even_on_direct_invocation() {
    for args in [
        &["agent", "spawn", "review"][..],
        &["agent", "spawn", "--model", "review"],
    ] {
        assert!(matches!(
            propose(args, false),
            CommandRunOutcome::Rendered { status: 2, .. }
        ));
    }
    for model in [
        "",
        ".",
        "..",
        "a/b",
        "a%2fb",
        "a?x",
        "a#b",
        "Upper",
        &"a".repeat(65),
    ] {
        assert!(
            matches!(
                propose(&["agent", "spawn", "--model", model, "review"], true),
                CommandRunOutcome::Rendered { status: 2, .. }
            ),
            "{model}"
        );
        assert!(
            serde_json::from_value::<SpawnInput>(json!({"model": model, "task": "review"}))
                .is_err()
        );
    }
}

#[test]
fn spawn_help_explains_the_effort_tradeoff_and_lists_the_accepted_levels() {
    let CommandRunOutcome::Rendered {
        stdout, status: 0, ..
    } = propose(&["agent", "spawn", "--help"], false)
    else {
        panic!("expected spawn help");
    };
    let help = stdout.split_whitespace().collect::<Vec<_>>().join(" ");
    for phrase in [
        "--effort <LEVEL>",
        "low for lookups and sorting",
        "high or above for hard reasoning",
        "Higher effort can cost more",
        "Not every model accepts every level",
        "none, minimal, low, medium, high, xhigh, max",
        "dekopon agent spawn --model reviewer --effort high",
    ] {
        assert!(help.contains(phrase), "{help}");
    }
}

struct Gateway {
    status: u16,
    reason: &'static str,
}

impl Port for Gateway {
    fn settings(&mut self) -> Option<String> {
        Some(r#"{"origin":"https://gateway.example/control/"}"#.to_owned())
    }

    fn send(&mut self, request: Request) -> Result<Response, HttpError> {
        assert_eq!(request.method, "POST");
        assert_eq!(
            request.uri,
            "https://gateway.example/control/v1/subagents/reviewer"
        );
        assert_eq!(
            request.headers,
            [Header::text("content-type", "application/json").unwrap()]
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
            json!({"task":"review", "input":"line one\n\"two\" €\n"})
        );
        Ok(Response {
            status: self.status,
            headers: Vec::new(),
            body: self.reason.as_bytes().to_vec(),
        })
    }

    fn stream(&mut self, _: StreamedRequest<'_>) -> Result<StreamedResponse, HttpError> {
        unreachable!()
    }
    fn now_unix_millis(&mut self) -> u64 {
        unreachable!()
    }
    fn now_nanos(&mut self) -> u64 {
        unreachable!()
    }
    fn fill_random(&mut self, _: &mut [u8]) {
        unreachable!()
    }
}

#[test]
fn native_spawn_reports_gateway_refusals_on_stderr() {
    for (status, reason, exit, expected) in [
        (400, "the request body is too large", 2, None),
        (
            401,
            "ignored",
            1,
            Some("gateway rejected the broker assertion"),
        ),
        (404, "unknown model", 1, None),
        (409, "unbudgeted model reviewer", 1, None),
        (429, "busy", 1, None),
        (502, "token budget exhausted", 1, None),
        (502, "cancelled", 1, None),
        (502, "failed\nmore details", 1, Some("failed")),
        (503, "ignored", 1, Some("gateway verifier unavailable")),
        (504, "deadline after 10 s", 1, None),
        (
            500,
            "ignored",
            1,
            Some("gateway request failed with HTTP status 500"),
        ),
    ] {
        let result = provider::with_port(Gateway { status, reason }, || {
            provider::invoke_native::<Control>(
                SPAWN,
                r#"{"model":"reviewer","task":"review"}"#,
                NativeStdio {
                    stdin: Some(Box::new("line one\n\"two\" €\n".as_bytes())),
                    stdout: Box::new(io::sink()),
                },
            )
        });
        assert_eq!(result.status, exit);
        assert_eq!(result.stderr, format!("{}\n", expected.unwrap_or(reason)));
    }
}
