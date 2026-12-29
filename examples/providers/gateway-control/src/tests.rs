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
                memory: None,
                secret_use: None,
            }
        );
    }
    for args in [
        &["agent", "inspect"][..],
        &["agent", "models"],
        &["agent", "message", "s7", "wrap it up"],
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
        "[s7 completed · reviewer high · 190 s · 41k tokens, 83% cached]",
        "dekopon agent spawn --model reviewer --effort high",
    ] {
        assert!(help.contains(phrase), "{help}");
    }
}

#[test]
fn spawn_and_message_send_only_named_files_in_order() {
    for mut args in [
        vec!["agent", "spawn", "--model", "reviewer"],
        vec!["agent", "message", "s7"],
    ] {
        args.extend([
            "--asset",
            "chat-asset:2",
            "--asset",
            "chat-asset:1",
            "review",
        ]);
        let CommandRunOutcome::Proposed { input, .. } = propose(&args, false) else {
            panic!("expected a proposal")
        };
        assert_eq!(input["assets"], json!(["chat-asset:2", "chat-asset:1"]));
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
        if request.uri.ends_with("/v1/settings") {
            assert_eq!(request.method, "PATCH");
            assert_eq!(request.body, b"{}");
        } else if request.method == "GET" {
            assert_eq!(request.uri, "https://gateway.example/control/v1/subagents");
            assert!(request.headers.is_empty());
            assert!(request.body.is_empty());
        } else if let Some(job) = request
            .uri
            .strip_prefix("https://gateway.example/control/v1/arrivals/message/")
        {
            assert_eq!(request.method, "POST");
            assert!(matches!(job, "parent" | "3" | "s7"), "{job}");
            assert_eq!(
                request.headers,
                [Header::text("content-type", "application/json").unwrap()]
            );
            assert_eq!(request.body, br#"{"text":"wrap it up","steer":false}"#);
            if self.status == 0 {
                return Err(HttpError {
                    code: HttpErrorCode::Timeout,
                    message: "lost response".to_owned(),
                });
            }
        } else {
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
                request.body,
                r#"{"task":"review","input":"line one\n\"two\" €\n"}"#.as_bytes()
            );
        }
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
        (
            408,
            "file selection interrupted. Try again next turn",
            1,
            None,
        ),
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
fn a_refused_settings_patch_prints_the_gateways_reason() {
    for (status, reason, exit, expected) in [
        (
            400,
            "unknown variable frist_token; use model",
            2,
            "unknown variable frist_token; use model",
        ),
        (
            403,
            "only footerTemplate here",
            1,
            "only footerTemplate here",
        ),
        (
            413,
            "the patch is over 4096 bytes",
            1,
            "the patch is over 4096 bytes",
        ),
        (404, "", 1, "gateway request failed with HTTP status 404"),
        (503, "", 1, "gateway request failed with HTTP status 503"),
    ] {
        let result = provider::with_port(Gateway { status, reason }, || {
            provider::invoke_native::<Control>(
                "gateway-control.settings.patch",
                r#"{"json":"{}"}"#,
                NativeStdio {
                    stdin: None,
                    stdout: Box::new(io::sink()),
                },
            )
        });
        assert_eq!(result.status, exit);
        assert_eq!(result.stderr, format!("{expected}\n"));
    }
}

#[test]
fn settings_help_shows_how_to_change_progress_and_the_line_and_whom_each_reaches() {
    for (args, phrases) in [
        (
            &["settings", "--help"][..],
            &[
                "Show your commands while you work",
                "the line under your answers in this conversation",
            ][..],
        ),
        (
            &["settings", "show", "--help"],
            &[
                "variables",
                "sample",
                "progressDetail",
                "a reaction on an answer",
            ],
        ),
        (
            &["settings", "patch", "--help"],
            &[
                "In a direct message it is that person's own choice",
                "one choice for everyone there, in every thread",
                r#"'{"set":{"progressDetail":"detailed"}}'"#,
                r#"'{"reset":["progressDetail"]}'"#,
                "until the gateway restarts",
                r#"'{"set":{"footerTemplate":"#,
                r#"'{"reset":["footerTemplate"]}'"#,
                r#""preview":true"#,
            ],
        ),
    ] {
        let CommandRunOutcome::Rendered {
            stdout, status: 0, ..
        } = propose(args, false)
        else {
            panic!("expected settings help");
        };
        print!("{stdout}");
        for phrase in phrases {
            assert!(stdout.contains(phrase), "{stdout}");
        }
        assert!(stdout.len() < 2048, "{} bytes", stdout.len());
    }
}

#[test]
fn inspect_selects_output_without_changing_the_capability_or_plain_input() {
    for (args, expected) in [
        (&["agent", "inspect"][..], json!({})),
        (&["agent", "inspect", "--config"], json!({"config":true})),
    ] {
        assert!(matches!(propose(args, false), CommandRunOutcome::Proposed {
            capability, input, memory: None, secret_use: None
        } if capability.as_str() == "gateway-control.agent.inspect" && input == expected));
    }
    let CommandRunOutcome::Rendered {
        stdout, status: 0, ..
    } = propose(&["agent", "inspect", "--help"], false)
    else {
        panic!("expected inspect help");
    };
    print!("{stdout}");
    assert!(stdout.contains("thousands of tokens"));
    assert!(stdout.contains("dekopon agent inspect --config | grep ' routes.yaml$'"));
    assert!(stdout.contains("GitHub"));
}

#[test]
fn inspect_keeps_plain_output_short_and_lists_one_line_per_config_file() {
    let route =
        r#"{"agent":"writer","configuredModel":"small","maxSteps":8,"maxCapabilityCalls":4}"#;
    let mut view: serde_json::Value = serde_json::from_str(route).unwrap();
    view["config"] = json!({
        "gateway":[{"path":"routes.yaml","blob":"a"},{"path":"review/SKILL.md","blob":"b"}],
        "broker":[{"path":"read policy\nnext.cedar","blob":"c"}]
    });
    let body = serde_json::to_vec(&view).unwrap();
    for (reply, expected) in [
        (Reply::Route, format!("{route}\n")),
        (
            Reply::Config,
            "gateway a routes.yaml\ngateway b review/SKILL.md\nbroker c read policy\\nnext.cedar\n"
                .into(),
        ),
    ] {
        let mut out = Vec::new();
        render(reply, &body, &mut out).unwrap();
        assert_eq!(out, expected.as_bytes());
    }
    let error = render(Reply::Config, route.as_bytes(), &mut Vec::new()).unwrap_err();
    assert!(matches!(error, ControlError::Inspection(_)));
    println!("{error}");
}

#[test]
fn the_first_help_page_and_invalid_model_point_to_the_read_only_listing() {
    let CommandRunOutcome::Rendered {
        stdout, status: 0, ..
    } = propose(&["--help"], false)
    else {
        panic!("expected help")
    };
    println!("{stdout}");
    for hint in [
        MODELS_HINT,
        "dekopon agent spawn --model NAME",
        PICKUP,
        LOGS,
        "dekopon settings show",
    ] {
        assert!(stdout.contains(hint), "{stdout}");
    }
    // The broker cuts a longer page, and the tips come last.
    assert!(stdout.len() < 2048, "{} bytes", stdout.len());
    let CommandRunOutcome::Rendered {
        stderr, status: 2, ..
    } = propose(
        &["agent", "spawn", "--model", "vendor/model", "review"],
        false,
    )
    else {
        panic!("expected usage")
    };
    assert!(
        stderr.contains("use the short name, without the vendor"),
        "{stderr}"
    );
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
            memory: None,
            secret_use: None,
        }
    );
}

#[test]
fn native_listing_aligns_names_and_marks_only_a_listed_current_model() {
    let mut response = json!({
        "you":"sol",
        "models":[
            {"name":"kimi","upstream":"moonshotai/kimi-k3.1-pro"},
            {"name":"luna","upstream":"gpt-6-luna","description":"quick lookups and sorting"},
            {"name":"sol","upstream":"gpt-6.2-sol","description":"writing and checking code"}
        ]
    });
    let format = |value| {
        serde_json::from_value::<models::Listing>(value)
            .unwrap()
            .to_string()
    };
    let page = "kimi  moonshotai/kimi-k3.1-pro\nluna  gpt-6-luna: quick lookups and sorting\nsol   gpt-6.2-sol: writing and checking code";
    assert_eq!(format(response.clone()), format!("{page} [you]\n"));
    response["models"][2]["upstream"] = json!("gpt\n6.2\u{2028}sol");
    assert_eq!(
        format(response.clone()),
        format!("{} [you]\n", page.replace("gpt-6.2-sol", "gpt 6.2 sol"))
    );
    response["models"][2]["upstream"] = json!("gpt-6.2-sol");
    response["you"] = json!(null);
    assert_eq!(format(response.clone()), format!("{page}\n"));
    response["models"] = json!([]);
    assert_eq!(
        format(response),
        "No models available, so do the work yourself.\n"
    );
}
#[test]
fn native_models_passes_on_the_gateway_hint_outside_a_turn_or_job() {
    let reason = "list models from a turn or a job";
    let result = provider::with_port(
        Gateway {
            status: 404,
            reason,
        },
        || {
            provider::invoke_native::<Control>(
                "gateway-control.agent.models",
                "{}",
                NativeStdio {
                    stdin: None,
                    stdout: Box::new(io::sink()),
                },
            )
        },
    );
    assert_eq!(result.status, 1);
    assert_eq!(result.stderr, format!("{reason}\n"));
}

#[test]
fn message_help_explains_the_cost_and_its_example_queues_by_default() {
    for (args, wanted) in [
        (&["--help"][..], PICKUP),
        (&["agent", "message", "--help"], PICKUP),
        (&["agent", "spawn", "--help"], PICKUP),
        (&["agent", "spawn", "--help"], "--asset <chat-asset:N>"),
        (&["agent", "message", "--help"], "--asset <chat-asset:N>"),
        (
            &["agent", "spawn", "--help"],
            "If a finished subagent here already looked into this, message its ID whoever started it. It keeps what it read.",
        ),
        (
            &["agent", "spawn", "--help"],
            "\n\nTips:\n  A task can take minutes. With & it works on after your reply, and its answer starts your next turn here.\n  [if agent.message] Once your script has ended, it can ask you a question. A script that waits has the answer in this turn, but can't be asked anything.\n",
        ),
        (
            &["agent", "message", "--help"],
            "that reply's tokens are lost",
        ),
        (
            &["agent", "message", "--help"],
            "Use parent for the agent that started you",
        ),
        (
            &["agent", "message", "--help"],
            "answer the ID shown in the question",
        ),
        (
            &["agent", "message", "--help"],
            "While the script waits for a subagent, that one can't ask, and a question from any other waits too.",
        ),
    ] {
        let CommandRunOutcome::Rendered {
            stdout, status: 0, ..
        } = propose(args, false)
        else {
            panic!("no help for {args:?}")
        };
        println!("{stdout}");
        assert!(stdout.contains(wanted), "{stdout}");
    }
    for to in ["s7", "3", "parent"] {
        assert!(matches!(
            propose(&["agent", "message", to, "r-7313"], false),
            CommandRunOutcome::Proposed { input, .. } if input["job"] == to
        ));
    }
    let mut args = vec!["agent", "message", "s7", "wrap it up"];
    for steer in [false, true] {
        if steer {
            args.push("--steer");
        }
        let CommandRunOutcome::Proposed {
            capability,
            input,
            memory: None,
            secret_use,
        } = propose(&args, false)
        else {
            panic!("no message proposal")
        };
        assert_eq!(capability.as_str(), "gateway-control.agent.message");
        assert_eq!(input, json!({"job":"s7","text":"wrap it up","steer":steer}));
        assert!(secret_use.is_none());
    }
    let question = propose(&["agent", "message", "parent", "which release?"], false);
    assert!(matches!(
        question,
        CommandRunOutcome::Proposed { input, .. }
            if input == json!({"job":"parent","text":"which release?","steer":false})
    ));
    for job in [
        "3.1", "0", "-1", "+1", "00", "01", "3/a", "3?", "3.", "3./a", ".1", "0.1", "1.0", "1.01",
        "1.+1", "3.1.1", "s", "s0", "s01", "s3.1", "s+1",
    ] {
        let CommandRunOutcome::Rendered {
            stderr, status: 2, ..
        } = propose(&["agent", "message", job, "hi"], false)
        else {
            panic!("{job} is not an address")
        };
        assert!(
            job == "-1"
                || stderr.contains(if job == "0" {
                    "to ask the agent that started you, use `parent`"
                } else {
                    "use the subagent ID"
                }),
            "{stderr}"
        );
    }
}

#[test]
fn native_message_preserves_the_refusal_or_reports_uncertain_delivery() {
    let reason =
        "job 3 has s41 \"Check the docs\" and s42 \"Check the tests\"; message one by its ID";
    for (job, status, expected) in [
        ("3", 400, reason),
        ("s7", 408, "file selection interrupted. Try again next turn"),
        (
            "s7",
            0,
            "could not get the subagent's answer (timeout). Check its work before starting again",
        ),
        (
            "parent",
            409,
            "the script that started you is waiting for you to finish; put this in your final answer",
        ),
        (
            "parent",
            0,
            "the question may or may not have been sent: timeout; carry on, and put it in your final answer if no answer comes",
        ),
    ] {
        let result = provider::with_port(
            Gateway {
                status,
                reason: expected,
            },
            || {
                provider::invoke_native::<Control>(
                    "gateway-control.agent.message",
                    &json!({"job":job,"text":"wrap it up"}).to_string(),
                    NativeStdio {
                        stdin: None,
                        stdout: Box::new(io::sink()),
                    },
                )
            },
        );
        assert_eq!(result.status, if status == 400 { 2 } else { 1 });
        assert_eq!(result.stderr, format!("{expected}\n"));
    }
}

#[test]
fn list_and_logs_propose_one_read_and_only_accept_a_step_boundary() {
    let capability = manifest::<Control>()
        .unwrap()
        .capabilities
        .into_iter()
        .find(|item| item.id.as_str() == "gateway-control.agent.logs")
        .unwrap();
    assert_eq!(capability.effect, EffectKind::ReadOnly);
    assert!(capability.description.contains("runs you started"));
    for command in ["list", "logs"] {
        let CommandRunOutcome::Rendered {
            stdout, status: 0, ..
        } = propose(&["agent", command, "--help"], false)
        else {
            panic!()
        };
        assert!(stdout.contains("shows only runs you started"), "{stdout}");
    }
    for (args, read) in [
        (&["agent", "list"][..], json!({"view":"list"})),
        (&["agent", "logs", "s7"], json!({"view":"logs","id":"s7"})),
        (
            &["agent", "logs", "s7", "--before", "41"],
            json!({"view":"logs","id":"s7","before":41}),
        ),
    ] {
        assert_eq!(
            propose(args, false),
            CommandRunOutcome::Proposed {
                capability: capability.id.clone(),
                input: json!({"read":read}),
                memory: None,
                secret_use: None
            }
        );
    }
    for args in [
        &["agent", "list", "--before", "1"][..],
        &["agent", "logs", "s7", "--before", "0"],
        &["agent", "logs", "s7", "--next", "2"],
        &["agent", "logs", "0"],
        &["agent", "logs", "s01"],
        &["agent", "logs", "1.2"],
    ] {
        assert!(
            matches!(
                propose(args, false),
                CommandRunOutcome::Rendered { status: 2, .. }
            ),
            "{args:?}"
        );
    }
    for read in [
        json!({"view":"list","before":3}),
        json!({"view":"logs","id":"7"}),
        json!({"view":"logs","id":"s7","extra":0}),
    ] {
        assert!(serde_json::from_value::<logs::Read>(read).is_err());
    }
}
