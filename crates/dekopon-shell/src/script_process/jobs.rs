use std::{
    collections::BTreeMap,
    fs::File,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use dekopon_concurrency::Mutex;
use dekopon_core::error_chain;
use dekopon_process::{JobId, JobSummary, LimitExceeded, SubagentHandle, TreeContext};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Host, worker::Control};
use crate::{
    CapabilityInvoker, FINISHED_JOBS, JobCompletion, JobControl, JobProgress, JobRead, JobRefusal,
    JobResult, JobRoom, JobSeed, JobWait, Kept, WholeOutput,
    job::{JobPart, LocalJobs, ReturnedFiles, Stored, cut_off},
};

#[derive(Deserialize, Serialize)]
enum Ask {
    // Its variables are a file of their own, which only the job's process reads.
    Start {
        text: Arc<str>,
        part: JobPart,
        variables: u64,
    },
    Files(JobId),
    File {
        text: Arc<str>,
        after: Duration,
        result: Arc<JobResult>,
    },
    Keep {
        bytes: u64,
    },
    Room,
    List,
    Wait(Vec<JobId>),
    Refresh(Vec<JobId>),
    Result(JobId),
    Kill(JobId),
    KillSubagent(SubagentHandle),
}

#[derive(Deserialize, Serialize)]
pub(super) enum Served {
    File { bytes: u64 },
    Limit(LimitExceeded),
    Failed(String),
}

#[derive(Deserialize, Serialize)]
struct Settled {
    id: JobId,
    answer: Result<JobWait, JobRefusal>,
    files: bool,
}

pub(super) struct Request {
    pub(super) asked: Stored,
    pub(super) attached: Option<File>,
}

// The gateway reads a whole request into its own memory, which nothing else limits.
const MOST_REQUEST_BYTES: u64 = 65 << 20;

fn oversized(bytes: u64) -> Option<String> {
    (bytes > MOST_REQUEST_BYTES)
        .then(|| format!("a job request of {bytes} bytes is over {MOST_REQUEST_BYTES}"))
}

struct Started {
    text: Arc<str>,
    completion: JobCompletion,
    files: Arc<ReturnedFiles>,
}

pub(super) struct Desk {
    local: Arc<LocalJobs>,
    started: Mutex<BTreeMap<JobId, Started>>,
    results: Mutex<BTreeMap<JobId, Arc<JobResult>>>,
}

fn remember(results: &Mutex<BTreeMap<JobId, Arc<JobResult>>>, id: JobId, result: &Arc<JobResult>) {
    let mut results = results.lock();
    results.insert(id, Arc::clone(result));
    if results.len() > FINISHED_JOBS {
        results.pop_first();
    }
}

impl Desk {
    pub(super) fn new() -> Self {
        Self {
            local: Arc::default(),
            started: Mutex::new("shell.script_process.started", BTreeMap::new()),
            results: Mutex::new("shell.script_process.results", BTreeMap::new()),
        }
    }

    pub(super) fn result(&self, id: JobId) -> Option<Arc<JobResult>> {
        self.results.lock().get(&id).cloned()
    }

    pub(super) fn serve(&self, host: Host<'_>, request: Request) -> (Served, Option<File>) {
        if let Some(cause) = oversized(request.asked.bytes) {
            return (Served::Failed(cause), None);
        }
        let served = request
            .asked
            .read()
            .and_then(|ask| self.answer(host, ask, request.attached));
        match served {
            Ok(Stored { file, bytes }) => (Served::File { bytes }, Some(file)),
            Err(error) => (Served::Failed(error_chain(&error)), None),
        }
    }

    fn answer(&self, host: Host<'_>, ask: Ask, attached: Option<File>) -> std::io::Result<Stored> {
        let control = host.invoker.job_control().unwrap_or(self.local.as_ref());
        match ask {
            Ask::Start {
                text,
                part,
                variables: bytes,
            } => {
                let file = attached.ok_or_else(|| lacking("a job", "variables"))?;
                let variables = Stored { file, bytes };
                Stored::of(&self.start(host, control, text, part, variables))
            }
            Ask::Files(id) => {
                let job = self.started.lock().remove(&id);
                job.and_then(|job| Arc::into_inner(job.files)?.into_inner())
                    .ok_or_else(|| lacking("the job", "files"))
            }
            Ask::File {
                text,
                after,
                result,
            } => {
                let now = Instant::now();
                let started = now.checked_sub(after).unwrap_or(now);
                let filed = control.file(text, started, Arc::clone(&result));
                if let Ok(id) = filed {
                    remember(&self.results, id, &result);
                }
                Stored::of(&filed)
            }
            Ask::Keep { bytes } => Stored::of(&attached.map_or(Kept::Nowhere, |file| {
                control.keep_output(host.invoker, &WholeOutput::of_copy(file, bytes))
            })),
            Ask::Room => Stored::of(&control.room(host.tree)),
            Ask::List => Stored::of(&control.list()),
            Ask::Wait(ids) => {
                let answers = control.wait(&ids, &|| host.tree.check_active().is_ok());
                for (&id, answer) in ids.iter().zip(&answers) {
                    if let Ok(JobWait::Interrupted) = answer {
                        let started = self.started.lock();
                        let text = started.get(&id).map(|job| &*job.text);
                        host.stopped_calls.lock().push(cut_off(id, text));
                    }
                }
                let settled = ids.into_iter().zip(answers);
                Stored::of(
                    &settled
                        .map(|(id, answer)| self.settled(id, answer))
                        .collect::<Vec<_>>(),
                )
            }
            Ask::Refresh(ids) => {
                let finished = ids.into_iter().filter_map(|id| {
                    let result = self.started.lock().get(&id)?.completion.finished()?;
                    Some(self.settled(id, Ok(JobWait::Exited(result))))
                });
                Stored::of(&finished.collect::<Vec<_>>())
            }
            Ask::Result(id) => Stored::of(&control.result(id)),
            Ask::KillSubagent(id) => Stored::of(&control.kill_subagent(id)),
            Ask::Kill(id) => Stored::of(&control.kill(id)),
        }
    }

    fn start(
        &self,
        host: Host<'_>,
        control: &dyn JobControl,
        text: Arc<str>,
        part: JobPart,
        variables: Stored,
    ) -> Result<JobId, JobRefusal> {
        let files = Arc::default();
        let completion = JobCompletion::default();
        let id = control.start(JobSeed {
            completion: completion.clone(),
            progress: JobProgress::for_job(host.tree, &host.limits),
            text: Arc::clone(&text),
            part,
            variables,
            files: Arc::downgrade(&files),
            tree: host.tree.clone(),
        })?;
        let started = Started {
            text,
            completion,
            files,
        };
        self.started.lock().insert(id, started);
        Ok(id)
    }

    fn settled(&self, id: JobId, answer: Result<JobWait, JobRefusal>) -> Settled {
        let mut files = false;
        if let Ok(JobWait::Exited(result)) = &answer {
            remember(&self.results, id, result);
            let mut started = self.started.lock();
            files = started
                .get(&id)
                .is_some_and(|job| job.files.get().is_some());
            if !files {
                started.remove(&id);
            }
        }
        Settled { id, answer, files }
    }
}

fn lacking(what: &str, part: &str) -> std::io::Error {
    std::io::Error::other(format!("{what} came without its {part}"))
}

fn unserved(cause: String) -> JobRefusal {
    dekopon_core::warn_event!(
        event: "shell_job_request_unserved",
        class: "unserved",
        error = cause
    );
    JobRefusal::Unserved
}

struct Remote {
    completion: JobCompletion,
    files: Option<Weak<ReturnedFiles>>,
}

pub(super) struct RemoteJobs {
    control: Arc<Control>,
    started: Mutex<BTreeMap<JobId, Remote>>,
    results: Mutex<BTreeMap<JobId, Arc<JobResult>>>,
}

impl RemoteJobs {
    pub(super) fn new(control: Arc<Control>) -> Self {
        Self {
            control,
            started: Mutex::new("shell.script_process.started", BTreeMap::new()),
            results: Mutex::new("shell.script_process.results", BTreeMap::new()),
        }
    }

    fn ask<T: DeserializeOwned>(
        &self,
        ask: &Ask,
        attached: Option<&File>,
    ) -> Result<T, JobRefusal> {
        self.stored(ask, attached)?
            .read()
            .map_err(|error| unserved(error_chain(&error)))
    }

    fn stored(&self, ask: &Ask, attached: Option<&File>) -> Result<Stored, JobRefusal> {
        let asked = Stored::of(ask).map_err(|error| unserved(error_chain(&error)))?;
        if let Some(cause) = oversized(asked.bytes) {
            return Err(unserved(cause));
        }
        match self.control.jobs(&asked, attached) {
            Ok((Served::File { bytes }, Some(answer))) => Ok(Stored::received((bytes, answer))),
            Ok((Served::File { .. }, None)) => Err(unserved("the answer had no file".to_owned())),
            Ok((Served::Limit(limit), _)) => Err(limit.into()),
            Ok((Served::Failed(cause), _)) => Err(unserved(cause)),
            Err(error) => Err(unserved(error_chain(&error))),
        }
    }

    fn settle(&self, settled: Settled) -> Result<JobWait, JobRefusal> {
        let Settled { id, answer, files } = settled;
        let started = self.started.lock().get_mut(&id).map(|job| {
            // Two stages can wait for one job, and the gateway hands its files over once.
            let held = if files { job.files.take() } else { None };
            (job.completion.clone(), held)
        });
        if let Some((completion, held)) = started {
            if let Some(held) = held.and_then(|held| held.upgrade()) {
                let stored = self.stored(&Ask::Files(id), None)?;
                held.get_or_init(|| stored);
            }
            if let Ok(JobWait::Exited(result)) = &answer {
                completion.publish(result);
            }
        }
        if let Ok(JobWait::Exited(result)) = &answer {
            remember(&self.results, id, result);
        }
        answer
    }
}

impl JobControl for RemoteJobs {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let ask = Ask::Start {
            text: seed.text,
            part: seed.part,
            variables: seed.variables.bytes,
        };
        let id = self.ask::<Result<JobId, JobRefusal>>(&ask, Some(&seed.variables.file))??;
        let job = Remote {
            completion: seed.completion,
            files: Some(seed.files),
        };
        self.started.lock().insert(id, job);
        Ok(id)
    }

    fn refresh(&self, ids: &[JobId]) {
        let started = self.started.lock();
        let ids: Vec<_> = ids
            .iter()
            .filter(|id| started.contains_key(id))
            .copied()
            .collect();
        drop(started);
        if ids.is_empty() {
            return;
        }
        match self.ask::<Vec<Settled>>(&Ask::Refresh(ids), None) {
            Ok(finished) => {
                for settled in finished {
                    let _exited = self.settle(settled);
                }
            }
            Err(error) => {
                tracing::debug!(name: "shell.jobs.unrefreshed", cause = %error, "shell.jobs.unrefreshed")
            }
        }
    }

    fn keep_output(&self, _: &dyn CapabilityInvoker, whole: &WholeOutput) -> Kept {
        let Some((file, bytes)) = whole.copy() else {
            return Kept::Nowhere;
        };
        self.ask(&Ask::Keep { bytes }, Some(file))
            .unwrap_or_else(|error| Kept::Failed {
                reason: error.to_string(),
            })
    }

    fn file(
        &self,
        text: Arc<str>,
        started: Instant,
        result: Arc<JobResult>,
    ) -> Result<JobId, JobRefusal> {
        let ask = Ask::File {
            text,
            after: started.elapsed(),
            result: Arc::clone(&result),
        };
        let id = self.ask::<Result<JobId, JobRefusal>>(&ask, None)??;
        remember(&self.results, id, &result);
        Ok(id)
    }

    fn room(&self, tree: &TreeContext) -> JobRoom {
        self.ask(&Ask::Room, None)
            .unwrap_or_else(|_traced| JobRoom::none(tree))
    }

    fn list(&self) -> Vec<JobSummary> {
        self.ask(&Ask::List, None).unwrap_or_default()
    }

    fn wait(&self, ids: &[JobId], _: &dyn Fn() -> bool) -> Vec<Result<JobWait, JobRefusal>> {
        match self.ask::<Vec<Settled>>(&Ask::Wait(ids.to_vec()), None) {
            Ok(settled) => settled
                .into_iter()
                .map(|settled| self.settle(settled))
                .collect(),
            Err(error) => ids.iter().map(|_| Err(error)).collect(),
        }
    }

    fn result(&self, id: JobId) -> Result<JobRead, JobRefusal> {
        self.ask::<Result<JobRead, JobRefusal>>(&Ask::Result(id), None)?
    }

    fn kill_subagent(&self, id: SubagentHandle) -> Result<(), JobRefusal> {
        self.ask::<Result<(), JobRefusal>>(&Ask::KillSubagent(id), None)?
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.ask::<Result<(), JobRefusal>>(&Ask::Kill(id), None)?
    }
}

#[cfg(test)]
mod tests {
    use dekopon_process::{CallBudget, CancelSignal, Limits};

    use super::*;
    use crate::builtins::test_support::NoCapabilities;

    #[test]
    fn a_job_request_over_its_limit_is_refused_unread() {
        let limits = Limits::default();
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads());
        let (over, _signal) = CancelSignal::pair();
        let stopped_calls = Mutex::new("shell.stopped_calls", Vec::new());
        let desk = Desk::new();
        let host = Host {
            job: None,
            invoker: &NoCapabilities,
            limits,
            tree: &tree,
            over: &over,
            stopped_calls: &stopped_calls,
            desk: &desk,
        };
        let served = |bytes| {
            let Stored { file, .. } = Stored::of(&Ask::List).unwrap();
            let asked = Stored { file, bytes };
            let attached = None;
            desk.serve(host, Request { asked, attached }).0
        };
        assert!(matches!(served(MOST_REQUEST_BYTES), Served::File { .. }));
        assert!(matches!(served(MOST_REQUEST_BYTES + 1), Served::Failed(_)));
    }
}
