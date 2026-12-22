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
        &["agent", "models"],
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

#[test]
fn the_first_help_page_and_invalid_model_point_to_the_read_only_listing() {
    let CommandRunOutcome::Rendered {
        stdout, status: 0, ..
    } = propose(&["--help"], false)
    else {
        panic!("expected help")
    };
    assert!(stdout.contains("dekopon agent models"), "{stdout}");
    let CommandRunOutcome::Rendered {
        stderr, status: 2, ..
    } = propose(
        &["agent", "spawn", "--model", "vendor/model", "review"],
        false,
    )
    else {
        panic!("expected usage")
    };
    assert!(stderr.trim_end().ends_with(MODELS_HINT), "{stderr}");
    let capability = manifest::<Control>()
        .unwrap()
        .capabilities
        .into_iter()
        .find(|item| item.id.as_str() == "gateway-control.agent.models")
        .unwrap();
    assert_eq!(capability.effect, EffectKind::ReadOnly);
    assert_eq!(
        propose(&["agent", "models"], false),
        CommandRunOutcome::Proposed {
            capability: capability.id,
            input: json!({}),
            secret_use: None,
        }
    );
}

#[test]
fn native_listing_aligns_names_and_shows_only_configured_budgets() {
    let mut response = json!({
        "you":"sol",
        "models":[
            {"name":"kimi","effort":"high","upstream":"moonshotai/kimi-k3.1-pro","standing":"usable"},
            {"name":"luna","effort":"low","upstream":"gpt-6-luna","description":"quick lookups and sorting","standing":"usable"},
            {"name":"sol","upstream":"gpt-6.2-sol","description":"writing and checking code","standing":"usable"}
        ],
        "room":{"seconds":265,"steps":100,"callsLeft":243,"quota":[]}
    });
    let format = |value| {
        serde_json::from_value::<models::Listing>(value)
            .unwrap()
            .to_string()
    };
    let base = "kimi  high     moonshotai/kimi-k3.1-pro\nluna  low      gpt-6-luna: quick lookups and sorting\nsol   default  gpt-6.2-sol: writing and checking code [you]\n\nEach subagent gets up to 265 s and 100 steps, and shares your 243 remaining capability calls. It resends your instructions and tools at every step, so do small jobs yourself.";
    assert_eq!(format(response.clone()), base);
    response["room"]["quota"] = json!([
        {"left":31_200_000,"limit":40_000_000,"window":"5-hour rolling window"},
        {"left":0,"limit":5_000,"window":"daily window"}
    ]);
    assert_eq!(
        format(response.clone()),
        format!(
            "{base}\nTokens left: 31.2M of 40M (5-hour rolling window). Every subagent draws on this.\nTokens left: 0 of 5k (daily window). Every subagent draws on this."
        )
    );
    response["models"][0]["standing"] = json!("outsideBudget");
    response["you"] = json!(null);
    let page = format(response);
    assert!(!page.contains("[you]"));
    assert!(page.starts_with(
        "kimi  high     moonshotai/kimi-k3.1-pro [not usable: outside your token budget]\n"
    ));
}
