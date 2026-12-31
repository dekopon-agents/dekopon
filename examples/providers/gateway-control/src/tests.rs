use super::*;
use dekopon_provider_sdk::{
    CommandRunOutcome, command, manifest,
    provider::{self, HttpError, NativeStdio, Port, Response, StreamedRequest, StreamedResponse},
};
use serde_json::json;

const SPAWN: &str = "gateway-control.agent.spawn";
const PATCH: &str = "gateway-control.settings.patch";
const MESSAGE: &str = "gateway-control.agent.message";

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
fn spawn_help_explains_effort_levels_and_how_to_overlap_work() {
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
        "dekopon agent spawn --model reviewer 'Check the tests.' & dekopon agent spawn --model reviewer 'Check the docs.' & wait # together; separate calls in one reply run one after another",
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

enum Gateway {
    Refusal { status: u16, reason: &'static str },
    Failure(HttpErrorCode),
}

impl Gateway {
    fn check(self, capability: &str, input: &str, exit: u8, expected: &str) {
        let result = provider::with_port(self, || {
            provider::invoke_native::<Control>(
                capability,
                input,
                NativeStdio {
                    stdin: None,
                    stdout: Box::new(io::sink()),
                },
            )
        });
        assert_eq!(result.status, exit, "{capability} {input}: {expected}");
        assert_eq!(
            result.stderr,
            format!("{expected}\n"),
            "{capability} {input}"
        );
    }
}

impl Port for Gateway {
    fn settings(&mut self) -> Option<String> {
        Some(r#"{"origin":"https://gateway.example/control/"}"#.to_owned())
    }

    fn send(&mut self, request: Request) -> Result<Response, HttpError> {
        let (status, reason) = match *self {
            Self::Failure(code) => {
                return Err(HttpError {
                    code,
                    message: "request failed".into(),
                });
            }
            Self::Refusal { status, reason } => (status, reason),
        };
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
            status,
            headers: Vec::new(),
            body: reason.as_bytes().to_vec(),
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
        (
            429,
            "the gateway has no room for another subagent right now, so this one didn't start. `jobs` shows your background work",
            75,
            None,
        ),
        (502, "token budget exhausted", 1, None),
        (502, "cancelled", 1, None),
        (502, "failed\nmore details", 1, Some("failed")),
        (503, "ignored", 1, Some("gateway verifier unavailable")),
        (504, "deadline after 10 s", 124, None),
        (
            500,
            "",
            1,
            Some("gateway request failed with HTTP status 500"),
        ),
    ] {
        let result = provider::with_port(Gateway::Refusal { status, reason }, || {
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
    for (status, reason, exit) in [
        (400, "unknown variable frist_token; use model", 2),
        (403, "only footerTemplate here", 1),
        (409, "this gateway saves no settings, so nothing changed", 1),
        (413, "the patch is over 4096 bytes", 1),
        (
            502,
            "the settings could not be saved; look with `dekopon settings show`",
            1,
        ),
        (404, "", 1),
        (503, "", 1),
    ] {
        let expected = if reason.is_empty() {
            format!("gateway request failed with HTTP status {status}")
        } else {
            reason.to_owned()
        };
        Gateway::Refusal { status, reason }.check(PATCH, r#"{"json":"{}"}"#, exit, &expected);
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
    Gateway::Refusal {
        status: 404,
        reason,
    }
    .check("gateway-control.agent.models", "{}", 1, reason);
}

#[test]
fn message_help_explains_the_cost_and_its_example_queues_by_default() {
    for (args, wanted) in [
        (&["--help"][..], PICKUP),
        (&["agent", "message", "--help"], PICKUP),
        (
            &["agent", "message", "--help"],
            "dekopon agent message s7 --model blue 'Finish.'",
        ),
        (&["agent", "spawn", "--help"], PICKUP),
        (&["agent", "spawn", "--help"], "--asset <chat-asset:N>"),
        (&["agent", "message", "--help"], "--asset <chat-asset:N>"),
        (
            &["agent", "spawn", "--help"],
            "If a finished subagent here already looked into this, message its ID whoever started it. It keeps what it read.",
        ),
        (
            &["agent", "spawn", "--help"],
            "\n\nTips:\n  A task can take minutes. In chat, use & to reply right away. Its answer starts your next turn.\n  Start it first and do your own part while it runs.\n  As a subagent, use a & b & wait to run independent work together. Use wait before answering. Your answer stops unfinished jobs and they never start a chat turn.\n  [if agent.message] In chat, once your script has ended, it can ask you a question. A script that waits has the answer in this turn, but can't be asked anything.\n",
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
    let CommandRunOutcome::Proposed { input, .. } = propose(
        &["agent", "message", "s7", "--model", "blue", "Finish."],
        false,
    ) else {
        panic!("no handoff proposal")
    };
    assert_eq!(
        input,
        json!({"job":"s7","model":"blue","text":"Finish.","steer":false})
    );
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
    for (job, status, exit, expected) in [
        ("3", 400, 2, reason),
        (
            "s7",
            408,
            1,
            "file selection interrupted. Try again next turn",
        ),
        ("s7", 408, 1, "the turn ended before the message was sent"),
        (
            "s7",
            502,
            1,
            "could not check access to subagent s7, so the message was not sent. Try again",
        ),
        (
            "s7",
            500,
            5,
            "message delivery was interrupted. Check the subagent's work before sending again",
        ),
        (
            "parent",
            409,
            1,
            "the script that started you is waiting for you to finish; put this in your final answer",
        ),
    ] {
        Gateway::Refusal {
            status,
            reason: expected,
        }
        .check(
            MESSAGE,
            &json!({"job":job,"text":"wrap it up"}).to_string(),
            exit,
            expected,
        );
    }
}

#[test]
fn native_http_failures_distinguish_unsent_writes_from_lost_answers() {
    use HttpErrorCode::*;
    let writes = [
        (SPAWN, r#"{"model":"reviewer","task":"review"}"#),
        (PATCH, r#"{"json":"{\"reset\":[\"progressDetail\"]}"}"#),
        (MESSAGE, r#"{"job":"s7","text":"finish"}"#),
        (MESSAGE, r#"{"job":"parent","text":"why?"}"#),
    ];
    let check = |code, exit, lines: [&str; 4]| {
        for ((capability, input), line) in writes.into_iter().zip(lines) {
            Gateway::Failure(code).check(capability, input, exit, line);
        }
    };
    for code in [
        InvalidMethod,
        InvalidUri,
        InvalidHeader,
        RequestTooLarge,
        HostCallLimit,
        Dns,
        Connect,
        Tls,
    ] {
        let failed = format!("the broker could not send the gateway control request: {code}");
        let unsent = format!("the message was not sent ({code})");
        check(code, 1, [&failed, &failed, &unsent, &failed]);
    }
    let denied = "check a subagent with jobs, or put a question for the agent that started you in your final answer";
    check(
        Denied,
        1,
        [
            "",
            "the broker could not send the gateway control request: denied",
            denied,
            denied,
        ],
    );
    for code in [Timeout, Protocol, Internal, ResponseTooLarge] {
        check(
            code,
            5,
            [
                &format!(
                    "the subagent may have started, but its answer was lost ({code}); `dekopon agent list`, if you have it, or `jobs` for background work shows whether it runs"
                ),
                &format!(
                    "the settings may have been saved, but the answer was lost ({code}); look with `dekopon settings show`"
                ),
                &format!(
                    "could not get the subagent's answer ({code}). Check its work before starting again"
                ),
                &format!(
                    "the question may or may not have been sent: {code}; carry on, and put it in your final answer if no answer comes"
                ),
            ],
        );
    }
}

#[test]
fn read_and_preview_timeouts_report_only_the_failed_request() {
    for (capability, input) in [
        ("gateway-control.settings.read", "{}"),
        (
            PATCH,
            r#"{"json":"{\"preview\":true,\"set\":{\"progressDetail\":\"plain\"}}"}"#,
        ),
        (
            "gateway-control.agent.logs",
            r#"{"read":{"view":"logs","id":"s7"}}"#,
        ),
        ("gateway-control.agent.models", "{}"),
    ] {
        Gateway::Failure(HttpErrorCode::Timeout).check(
            capability,
            input,
            1,
            "the broker could not send the gateway control request: timeout",
        );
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
