use super::jobs_e2e::{ProbeInvoker, host_stub_broker, until};
use super::*;
use crate::jobs::{JobContext, Jobs};
use dekopon_process::{ExitCode, Limits};
use dekopon_shell::{Interpreter, ScriptOutcome};
use dekopon_test_support::{GREEDY_OUTPUT, GREEDY_SCRIPTS};

const GROWS: &str = "x=aaaaaaaa; while true; do x=\"$x$x\"; done";
struct Chat {
    _directory: tempfile::TempDir,
    jobs: Arc<Jobs>,
    notices: crate::jobs::tests::Notices,
    invoker: ProbeInvoker,
    shell: Interpreter,
}

impl Chat {
    async fn with_jobs_ending_after(timeout: Duration) -> Self {
        let directory = temporary();
        let (broker, _observed) =
            host_stub_broker(directory.path(), listings(9, &["cli-probe.upper"])).await;
        Self::new(directory, broker, timeout)
    }

    fn new(directory: tempfile::TempDir, broker: ResolvedBroker, timeout: Duration) -> Self {
        let jobs = Arc::new(Jobs::new(3, crate::threads::Owner::new(32)));
        let inbound = message("run");
        let anchor = crate::wake::Anchor::for_job(&inbound, &route(model_config())).unwrap();
        let limits = Limits::default();
        let job_limits = Limits { timeout, ..limits };
        let context = JobContext::for_turn(Arc::clone(&jobs), &inbound, anchor, broker, job_limits);
        Self {
            _directory: directory,
            notices: jobs.take_notices(),
            jobs,
            invoker: ProbeInvoker(context),
            shell: Interpreter::new(limits, dekopon_test_support::shell_threads()),
        }
    }

    fn run(&self, script: &str) -> ScriptOutcome {
        tokio::task::block_in_place(|| self.shell.run(script, &self.invoker))
    }

    async fn notice(&mut self) -> String {
        tokio::time::timeout(Duration::from_secs(20), self.notices.recv())
            .await
            .expect("the job reports")
            .expect("a notice")
            .text
    }

    fn result(&self, job: u64) -> serde_json::Value {
        let read = self.run(&format!("jobs --result {job}"));
        serde_json::from_str(&read.output).unwrap_or_else(|_| panic!("{read:?}"))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_outlives_a_script_that_ran_out_of_memory_and_reports() {
    struct ReleaseOnDrop<'a>(&'a HeldRun);

    impl Drop for ReleaseOnDrop<'_> {
        fn drop(&mut self) {
            self.0.release.notify_one();
        }
    }

    let directory = temporary();
    let gate = Arc::new(HeldRun::default());
    let (broker, _observed) = scripted_broker(
        directory.path(),
        vec![
            plain_response(probe_listing()),
            plain_response(rendered("", "", 0)),
        ],
        &[],
        Some(Arc::clone(&gate)),
    )
    .await;
    let mut chat = Chat::new(directory, broker, Duration::from_secs(30));
    let release = ReleaseOnDrop(&gate);
    let script = format!("word=outlived; {{ probe gate && echo $word; }} & {GROWS}");
    let started = chat.run(&script);
    let said = GREEDY_OUTPUT.strip_prefix("said\n").unwrap();
    assert_eq!(started.exit_code, ExitCode::SYNTAX);
    assert_eq!(started.output, format!("[1]\n{said}"));
    tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
        .await
        .expect("the background job reached the broker");
    assert_eq!(chat.result(1)["outcome"], "running");
    drop(release);
    let notice = chat.notice().await;
    assert!(
        notice.starts_with("[gateway: job 1 finished, exit 0, "),
        "{notice}"
    );
    assert!(notice.ends_with("\noutlived"), "{notice}");
    let result = chat.result(1);
    assert_eq!(result["outcome"], "succeeded");
    assert_eq!(result["exit"], 0);
    assert_eq!(result["output"], "outlived");
    tokio::time::timeout(Duration::from_secs(10), chat.jobs.thread_owner.drain())
        .await
        .expect("the job thread finished");
    assert_eq!(
        chat.notices.try_recv().unwrap_err(),
        tokio::sync::mpsc::error::TryRecvError::Empty
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_keeps_what_it_printed_however_it_ended() {
    let cancelled = "dekopon-shell: script cancelled";
    let too_long = "dekopon-shell: script exceeded its 3000ms deadline";
    for (rest, kill, outcome, exit, said) in [
        ("sleep 60", true, "killed", 130, cancelled),
        ("sleep 60", false, "deadline", 124, too_long),
    ] {
        let mut chat = Chat::with_jobs_ending_after(Duration::from_secs(3)).await;
        let started = chat.run(&format!("{{ echo a line; {rest}; }} &"));
        assert_eq!(started.output, "[1]");
        if kill {
            until(Duration::from_secs(10), || {
                chat.result(1)["output"] == "a line"
            })
            .await;
            assert_eq!(chat.run("kill 1").exit_code, ExitCode::SUCCESS);
            until(Duration::from_secs(10), || {
                chat.result(1)["outcome"] != "running"
            })
            .await;
        } else {
            let notice = chat.notice().await;
            assert!(notice.contains("a line"), "{notice}");
        }
        let result = chat.result(1);
        assert_eq!(result["outcome"], outcome, "{result}");
        assert_eq!(result["exit"], exit, "{result}");
        assert_eq!(result["output"], format!("a line\n{said}"), "{result}");
        assert_eq!(chat.run("echo next & wait").output, "[2]\nnext");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_needs_too_much_memory_ends_alone_and_says_why() {
    let mut chat = Chat::with_jobs_ending_after(Duration::from_secs(30)).await;
    for (greedy, job) in GREEDY_SCRIPTS.into_iter().zip(1..) {
        let started = chat.run(&format!("{{ {greedy}; }} &"));
        assert_eq!(started.output, format!("[{job}]"), "{greedy}");
        let notice = chat.notice().await;
        assert!(notice.ends_with(GREEDY_OUTPUT), "{greedy}: {notice}");
        let result = chat.result(job);
        assert_eq!(result["outcome"], "failed", "{greedy}: {result}");
        assert_eq!(result["exit"], 2, "{greedy}: {result}");
        assert_eq!(result["output"], GREEDY_OUTPUT, "{greedy}");
    }
    assert_eq!(chat.run("echo next & wait").output, "[5]\nnext");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_process_cannot_hold_the_variables_runs_in_the_foreground_and_tells_nobody() {
    let mut chat = Chat::with_jobs_ending_after(Duration::from_secs(30)).await;
    // Reading an array's text back takes more than twice its size; the script itself can afford one more copy.
    let held = "p=aaaaabbbbbccccccc; i=0; while [ $i -lt 20 ]; do p=\"$p$p\"; i=$((i+1)); done; \
                y=(\"$p$p$p$p\"); z=\"$p$p\"; p=";
    let ran = chat.run(&format!("{held}; echo ${{#z}} & wait; jobs --result 1"));
    let (said, result) = ran
        .output
        .rsplit_once('\n')
        .unwrap_or_else(|| panic!("{ran:?}"));
    assert_eq!(
        said,
        "a process of its own could not start with a copy of the variables, so this job runs in the foreground\n[1]\n35651584"
    );
    assert!(result.contains("\"outcome\":\"succeeded\""), "{result}");
    assert_eq!(chat.jobs.free_permits(), 3);
    assert_eq!(
        chat.notices.try_recv().unwrap_err(),
        tokio::sync::mpsc::error::TryRecvError::Empty
    );
    assert_eq!(chat.run("echo next & wait").output, "[2]\nnext");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_jobs_files_reach_its_script_after_wait_from_a_job_inside_a_job_too() {
    let chat = Chat::with_jobs_ending_after(Duration::from_secs(30)).await;
    let ran = chat
        .run("{ echo in > inner & wait; echo out > outer; } > said & wait; cat said inner outer");
    assert_eq!(ran.output, "[1]\n[2]\nin\nout", "{ran:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_reads_a_100_mib_variable_within_its_own_limit() {
    let chat = Chat::with_jobs_ending_after(Duration::from_secs(30)).await;
    // Doubling a quoted variable holds two and a half times its result, and Linux counts stacks too.
    let held = "part=aaaaabbbbbcccccdddddeeeee; i=0; while [ $i -lt 18 ]; do part=$part$part; i=$((i+1)); done; \
                x=; i=0; while [ $i -lt 16 ]; do x+=$part; i=$((i+1)); done";
    let ran = chat.run(&format!("{held}; echo ${{#x}} & wait"));
    assert_eq!(ran.output, "[1]\n104857600", "{ran:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stage_waits_for_the_jobs_writing_into_its_pipe_and_they_do_not_report_again() {
    let mut chat = Chat::with_jobs_ending_after(Duration::from_secs(30)).await;
    let ran = chat.run(
        "for n in 3 1 2; do { sleep 2.$n; echo $n; exit $n; } & done | sort; wait; wait 1; echo $?",
    );
    assert_eq!(ran.output, "1\n2\n3\n[1]\n[2]\n[3]\n3");
    assert_eq!(chat.jobs.free_permits(), 3);
    let ran = chat.run("{ { sleep 2; echo late; } > f & echo now; } | cat");
    assert_eq!(ran.output, "now\n[4]");
    let notice = chat.notice().await;
    assert!(notice.starts_with("[gateway: job 4 finished"), "{notice}");
    assert!(chat.notices.try_recv().is_err());
}
