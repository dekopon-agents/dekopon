use dekopon_process::{CallBudget, ExitCode, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, ProbeRun, RunCall,
    RunResult, ScriptOutcome, Streams,
};
use dekopon_test_support::{GREEDY_OUTPUT, GREEDY_SCRIPTS, shell_threads};

use super::*;

#[derive(Default)]
struct Meeting {
    running: AtomicBool,
    over: AtomicBool,
}

impl Meeting {
    fn wait_for_meet(&self, script: &thread::ScopedJoinHandle<'_, ScriptOutcome>) -> bool {
        while !self.running.load(Ordering::Acquire) {
            if script.is_finished() {
                return false;
            }
            thread::sleep(Duration::from_millis(5));
        }
        true
    }
}

impl CapabilityInvoker for Meeting {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn command_words(&self) -> Vec<String> {
        vec!["meet".to_owned()]
    }

    fn run(&self, _: RunCall, _: Streams, tree: &TreeContext) -> RunResult {
        self.running.store(true, Ordering::Release);
        while !self.over.load(Ordering::Acquire) && tree.check_active().is_ok() {
            thread::sleep(Duration::from_millis(5));
        }
        RunResult::Returned(CapabilityCallResult::Succeeded)
    }

    fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

fn shell() -> Interpreter {
    let _already_set =
        dekopon_shell::set_worker_executable(env!("CARGO_BIN_EXE_dekopon-gatewayd").into());
    Interpreter::new(Limits::default(), shell_threads())
}

fn check(script: &str, invoker: &dyn CapabilityInvoker) -> ScriptOutcome {
    shell().run_probe(script, ProbeRun::Tick(""), invoker)
}

fn exited_before_meet(name: &str, outcome: ScriptOutcome) -> ! {
    panic!(
        "{name} exited before meet (exit code {}): {}",
        outcome.exit_code, outcome.output
    );
}

#[test]
fn a_check_past_its_memory_ends_alone_and_says_why() {
    let spans = dekopon_test_support::ExportedSpans::default();
    let subscriber = tracing_subscriber::registry().with(spans.layer());
    let beside = Meeting::default();
    let here = Meeting::default();
    let script = "echo before; meet; echo after";
    let runner = shell();
    let tree = TreeContext::new(Limits::default(), CallBudget::new(1), shell_threads());
    let (grown, checked, ran) = thread::scope(|scope| {
        let checked = scope.spawn(|| check(script, &beside));
        if !beside.wait_for_meet(&checked) {
            exited_before_meet("probe", checked.join().unwrap());
        }
        let ran = scope.spawn(|| runner.run_with_tree(script, &here, &tree));
        let grown = here.wait_for_meet(&ran).then(|| {
            tracing::subscriber::with_default(subscriber, || {
                check(GREEDY_SCRIPTS[0], &Meeting::default())
            })
        });
        here.over.store(true, Ordering::Release);
        beside.over.store(true, Ordering::Release);
        let checked = checked.join().unwrap();
        let ran = ran.join().unwrap();
        let Some(grown) = grown else {
            exited_before_meet("script with its own tree", ran);
        };
        (grown, checked, ran)
    });
    assert_eq!(grown.span_outcome(), dekopon_core::SpanOutcome::OverLimit);
    assert_eq!(grown.output, GREEDY_OUTPUT);
    assert_eq!(grown.exit_code, ExitCode::SYNTAX);
    for outcome in [checked, ran] {
        assert_eq!(outcome.output, "before\nafter");
        assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
    }
    for name in ["shell.script", "shell.command"] {
        spans.assert_outcome(name, "over_limit");
        assert!(
            spans
                .find(
                    name,
                    &[("outcome", "over_limit"), ("error.type", "out-of-memory")]
                )
                .is_some()
        );
    }
}

#[test]
fn six_stages_holding_128_mib_fit_in_a_checks_memory() {
    let held = "awk 'BEGIN { s = \"aaaaaaaa\"; for (i = 0; i < 24; i++) s = s s; print length(s) }' \
                | cat | cat | cat | cat | cat";
    let outcome = check(held, &Meeting::default());
    assert_eq!(outcome.output, "134217728");
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS);
}

#[test]
fn a_script_that_needs_too_much_memory_ends_alone_beside_another_chats() {
    for greedy in GREEDY_SCRIPTS {
        let ended = AtomicBool::new(false);
        let (outcome, beside) = thread::scope(|scope| {
            let beside = scope.spawn(|| {
                let mut outputs = Vec::new();
                while !ended.load(Ordering::Acquire) {
                    let script =
                        "printf '3\\n1\\n2\\n' | sort -r | awk '{ sum += $1 } END { print sum }'; echo done";
                    outputs.push(shell().run(script, &Meeting::default()).output);
                }
                outputs
            });
            let outcome = shell().run(greedy, &Meeting::default());
            ended.store(true, Ordering::Release);
            (outcome, beside.join().unwrap())
        });
        assert_eq!(outcome.output, GREEDY_OUTPUT, "{greedy}");
        assert_eq!(outcome.exit_code, ExitCode::SYNTAX, "{greedy}");
        assert!(!beside.is_empty(), "{greedy}");
        assert!(
            beside.iter().all(|output| output == "6\ndone"),
            "{beside:?}"
        );
    }
}

async fn hanging_fetch() -> (tokio::net::TcpListener, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the hanging fetch binds");
    let host = listener.local_addr().expect("its address").to_string();
    (listener, host)
}

enum Ends {
    Stop,
    TimeLimit,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_script_cut_off_in_a_command_still_gives_its_finished_jobs_output_and_names_the_command()
{
    let audit = Audit::exclusive().await;
    for ends in [Ends::Stop, Ends::TimeLimit] {
        let (listener, host) = hanging_fetch().await;
        let script = format!(
            "echo printed; echo finished & sleep 1; httpprobe fetch --uri http://{host}/; echo never"
        );
        let fixture = boot_with(
            temporary(),
            vec![bash_tool_call("cut", &script), final_answer("Done.")],
            "off",
            false,
            &Timing {
                jobs: true,
                fetch_host: Some(host),
                script_timeout_ms: match ends {
                    Ends::Stop => None,
                    Ends::TimeLimit => Some(3_000),
                },
                ..Timing::default()
            },
        )
        .await;
        let socket = fixture.socket();
        let asking = tokio::task::spawn_blocking(move || ask(&socket, "fetch it"));
        let (_hanging, _) = listener.accept().await.expect("the script fetches");
        match ends {
            Ends::Stop => {
                let socket = fixture.socket();
                tokio::task::spawn_blocking(move || post(&socket, "alice", "dalice", None, "stop"))
                    .await
                    .expect("the stop is sent");
            }
            Ends::TimeLimit => {}
        }
        asking.await.expect("the turn ends");
        let output = || {
            let records = audit.capture.records();
            let result = records
                .iter()
                .find(|record| record.field("audit.event") == Some("agent.tool.output"))?;
            result.field("output").map(str::to_owned)
        };
        while output().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let closing = match ends {
            Ends::Stop => "script cancelled",
            Ends::TimeLimit => "script exceeded its 3000ms deadline",
        };
        assert_eq!(
            output().unwrap(),
            format!(
                "printed\n[1]\nfinished\nhttpprobe: stopped while running; it may have completed\ndekopon-shell: {closing}"
            )
        );
        audit.capture.clear();
        fixture.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_script_reads_all_of_a_five_mebibyte_file_its_job_wrote() {
    let _audit = Audit::unread().await;
    let nested = format!(
        "{}echo deep;{}",
        "if true; then ".repeat(60),
        " fi;".repeat(60)
    );
    let script = format!(
        r#"deep() {{ {nested} }}
say() {{ echo said; }}
prefix=line
{{ say; awk -v prefix="$prefix" 'BEGIN {{ for (i = 0; i < 5120; i++) printf "%s%01019d\n", prefix, i }}' > big; }} &
wait
cat big | wc -c
awk '$0 != sprintf("line%01019d", NR - 1) {{ wrong++ }} END {{ print NR, wrong + 0 }}' big"#
    );
    let fixture = boot_with(
        temporary(),
        vec![bash_tool_call("big", &script), final_answer("Done.")],
        "off",
        false,
        &Timing {
            jobs: true,
            ..Timing::default()
        },
    )
    .await;
    let socket = fixture.socket();
    let reply = tokio::task::spawn_blocking(move || ask(&socket, "write it"))
        .await
        .expect("the turn ends");
    assert_eq!(reply, "Done.");
    assert_eq!(
        fixture.tool_result("big"),
        "[1]\nsaid\n5242880\n5120 0\n[exit code: 0]"
    );
    fixture.shutdown().await;
}
