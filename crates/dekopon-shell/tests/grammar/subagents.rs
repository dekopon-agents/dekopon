use super::*;
use parking_lot::Condvar;
use std::{io::Read, os::unix::net::UnixStream, sync::Arc, thread::JoinHandle};

const PAGE: &str = include_str!("../../../../examples/providers/gateway-control/src/lib.rs");
const ONE: &str = "gh pr diff 12 -R o/r | dekopon agent spawn --model NAME 'Find the bug in this change.' &  # works on after your reply; its answer starts your next turn here";
const SEVERAL: &str = "dekopon agent spawn --model NAME 'Check the tests.' & dekopon agent spawn --model NAME 'Check the docs.' & wait  # several at once";

#[derive(Default)]
struct Subagents {
    started: Mutex<usize>,
    another: Condvar,
}

impl CapabilityInvoker for Subagents {
    fn granted(&self) -> Vec<String> {
        Vec::new()
    }

    fn has_command_word(&self, word: &str) -> bool {
        ["gh", "dekopon"].contains(&word)
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        mut streams: dekopon_shell::Streams,
        _tree: &TreeContext,
    ) -> dekopon_shell::RunResult {
        if call.word == "gh" {
            return dekopon_shell::render_command(streams, "the diff\n", String::new(), 0);
        }
        let mut piped = String::new();
        if let Some(stdin) = streams.stdin.take() {
            UnixStream::from(stdin).read_to_string(&mut piped).unwrap();
        }
        let mut started = self.started.lock();
        *started += 1;
        self.another.notify_all();
        let alone = self
            .another
            .wait_while_for(
                &mut started,
                |started| *started < 2,
                Duration::from_secs(20),
            )
            .timed_out();
        let end = if alone { "ran alone" } else { "overlapped" };
        let task = call.argv.last().unwrap();
        dekopon_shell::render_command(streams, &format!("{piped}{task} {end}\n"), String::new(), 0)
    }

    fn invoke(
        &self,
        _proposal: dekopon_shell::CommandProposal,
        _streams: dekopon_shell::Streams,
        _tree: &TreeContext,
    ) -> CapabilityCallResult {
        CapabilityCallResult::NotFound
    }
}

#[derive(Default)]
struct Parent {
    subagents: Arc<Subagents>,
    running: Mutex<Vec<JoinHandle<dekopon_shell::JobOutput>>>,
    jobs: StubJobs,
}

impl CapabilityInvoker for Parent {
    fn granted(&self) -> Vec<String> {
        self.subagents.granted()
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        Some(self)
    }

    fn invoke(
        &self,
        proposal: dekopon_shell::CommandProposal,
        streams: dekopon_shell::Streams,
        tree: &TreeContext,
    ) -> CapabilityCallResult {
        self.subagents.invoke(proposal, streams, tree)
    }
}

impl JobControl for Parent {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let subagents = Arc::clone(&self.subagents);
        let mut running = self.running.lock();
        running.push(std::thread::spawn(move || run_job(seed, &*subagents)));
        Ok(JobId::new(running.len() as u64))
    }

    fn list(&self) -> Vec<JobSummary> {
        self.jobs.list()
    }

    fn wait(
        &self,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        for job in self.running.lock().drain(..) {
            self.jobs.outputs.lock().push(job.join().unwrap());
        }
        self.jobs.wait(ids, keep_waiting)
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.jobs.kill(id)
    }
}

#[test]
fn the_first_help_pages_example_starts_both_subagents_before_either_ends() {
    assert!(PAGE.contains(SEVERAL));
    let outcome =
        Interpreter::new(Limits::default(), shell_threads()).run(SEVERAL, &Parent::default());
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(
        outcome.output,
        "[1]\n[2]\nCheck the tests. overlapped\nCheck the docs. overlapped"
    );
}

#[test]
fn the_first_help_pages_piped_example_ends_the_script_while_its_subagent_works() {
    assert!(PAGE.contains(ONE));
    let parent = Parent::default();
    let outcome = Interpreter::new(Limits::default(), shell_threads()).run(ONE, &parent);
    assert_eq!(outcome.exit_code, ExitCode::SUCCESS, "{outcome:?}");
    assert_eq!(outcome.output, "[1]");
    let job = parent.running.lock().pop().unwrap();
    assert!(!job.is_finished());
    *parent.subagents.started.lock() += 1;
    parent.subagents.another.notify_all();
    let (answer, _) = job.join().unwrap().fit(|_| true).unwrap();
    assert_eq!(answer, "the diff\nFind the bug in this change. overlapped");
}
