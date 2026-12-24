use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, BufWriter, Read as _, Seek as _, Write as _},
    sync::{Arc, OnceLock, Weak},
    time::{Duration, Instant},
};

use dekopon_concurrency::Mutex;
use dekopon_core::error_chain;
use dekopon_process::{JobId, JobSummary, LimitExceeded, TreeContext};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Host, worker::Control};
use crate::{
    CapabilityInvoker, FINISHED_JOBS, JobCompletion, JobControl, JobProgress, JobRead, JobRefusal,
    JobResult, JobRoom, JobSeed, JobWait, Kept, WholeOutput,
    interp::{CapturedBytes, JobScope, Variables},
    job::{Files, LocalJobs, ReturnedFile, ReturnedFiles, Written},
    parser::{Definitions, parse_defining},
};

#[derive(Deserialize, Serialize)]
enum Ask {
    Start {
        statement: usize,
        text: Arc<str>,
        functions: BTreeMap<String, usize>,
        variables: Variables,
    },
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
}

#[derive(Deserialize, Serialize)]
pub(super) enum Served {
    File { bytes: u64 },
    Limit(LimitExceeded),
    Failed(String),
}

#[derive(Deserialize, Serialize)]
struct FinishedFile {
    written: Written,
    bytes: CapturedBytes,
}

type FinishedFiles = Result<BTreeMap<String, FinishedFile>, LimitExceeded>;

#[derive(Deserialize, Serialize)]
struct Settled {
    id: JobId,
    answer: Result<JobWait, JobRefusal>,
    files: Option<FinishedFiles>,
}

pub(super) struct Request {
    pub(super) bytes: u64,
    pub(super) file: File,
    pub(super) spool: Option<File>,
}

// JSON at most doubles text, but for control characters.
fn most_bytes(max_value_bytes: u64) -> u64 {
    max_value_bytes.saturating_mul(2).saturating_add(1 << 20)
}

fn written<T: Serialize>(value: &T) -> std::io::Result<(File, u64)> {
    let mut writer = BufWriter::new(tempfile::tempfile()?);
    serde_json::to_writer(&mut writer, value)?;
    writer.flush()?;
    let mut file = writer.into_inner().map_err(std::io::Error::from)?;
    let bytes = file.stream_position()?;
    Ok((file, bytes))
}

fn read<T: DeserializeOwned>(mut file: File, bytes: u64) -> std::io::Result<T> {
    file.rewind()?;
    Ok(serde_json::from_reader(BufReader::new(file.take(bytes)))?)
}

struct Started {
    completion: JobCompletion,
    files: Arc<ReturnedFiles>,
}

pub(super) struct Desk<'a> {
    script: &'a str,
    background: bool,
    definitions: OnceLock<Definitions>,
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

impl<'a> Desk<'a> {
    pub(super) fn new(script: &'a str, background: bool) -> Self {
        Self {
            script,
            background,
            definitions: OnceLock::new(),
            local: Arc::default(),
            started: Mutex::new("shell.script_process.started", BTreeMap::new()),
            results: Mutex::new("shell.script_process.results", BTreeMap::new()),
        }
    }

    pub(super) fn result(&self, id: JobId) -> Option<Arc<JobResult>> {
        self.results.lock().get(&id).cloned()
    }

    pub(super) fn serve(&self, host: Host<'_>, request: Request) -> (Served, Option<File>) {
        let maximum = host.tree.limits().max_value_bytes;
        if request.bytes > most_bytes(maximum) {
            return (Served::Limit(LimitExceeded::ValueBytes { maximum }), None);
        }
        let served =
            read(request.file, request.bytes).and_then(|ask| self.answer(host, ask, request.spool));
        match served {
            Ok((file, bytes)) => (Served::File { bytes }, Some(file)),
            Err(error) => (Served::Failed(error_chain(&error)), None),
        }
    }

    fn answer(
        &self,
        host: Host<'_>,
        ask: Ask,
        spool: Option<File>,
    ) -> std::io::Result<(File, u64)> {
        let control = host
            .invoker
            .job_control()
            .filter(|_| self.background)
            .unwrap_or(self.local.as_ref());
        match ask {
            Ask::Start {
                statement,
                text,
                functions,
                variables,
            } => written(&self.start(host, control, (statement, text), &functions, variables)),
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
                written(&filed)
            }
            Ask::Keep { bytes } => written(&spool.map_or(Kept::Nowhere, |file| {
                control.keep_output(host.invoker, &WholeOutput::of_copy(file, bytes))
            })),
            Ask::Room => written(&control.room(host.tree)),
            Ask::List => written(&control.list()),
            Ask::Wait(ids) => {
                let answers = control.wait(&ids, &|| host.tree.check_active().is_ok());
                let settled = ids.into_iter().zip(answers);
                written(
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
                written(&finished.collect::<Vec<_>>())
            }
            Ask::Result(id) => written(&control.result(id)),
            Ask::Kill(id) => written(&control.kill(id)),
        }
    }

    fn start(
        &self,
        host: Host<'_>,
        control: &dyn JobControl,
        (statement, text): (usize, Arc<str>),
        functions: &BTreeMap<String, usize>,
        mut variables: Variables,
    ) -> Result<JobId, JobRefusal> {
        let definitions = self.definitions.get_or_init(|| {
            parse_defining(self.script)
                .map(|(_, definitions)| definitions)
                .unwrap_or_default()
        });
        let functions = functions
            .iter()
            .map(|(name, number)| Some((name.clone(), definitions.function(*number)?)))
            .collect::<Option<BTreeMap<_, _>>>();
        let (Some(statement), Some(functions)) = (definitions.job(statement), functions) else {
            return Err(JobRefusal::Unserved);
        };
        variables.charge_frames(host.tree)?;
        let files = Arc::default();
        let completion = JobCompletion::default();
        let id = control.start(JobSeed {
            completion: completion.clone(),
            progress: JobProgress::for_job(host.tree, &host.limits),
            statement,
            text,
            scope: JobScope {
                local: Arc::clone(&self.local),
                files: Arc::downgrade(&files),
                functions,
                variables,
            },
            tree: host.tree.clone(),
        })?;
        self.started
            .lock()
            .insert(id, Started { completion, files });
        Ok(id)
    }

    fn settled(&self, id: JobId, answer: Result<JobWait, JobRefusal>) -> Settled {
        if let Ok(JobWait::Exited(result)) = &answer {
            remember(&self.results, id, result);
        }
        let mut started = self.started.lock();
        let written = started
            .get(&id)
            .is_some_and(|job| job.files.get().is_some());
        let finished = started.remove(&id).filter(|_| written);
        drop(started);
        let files = finished
            .and_then(|job| Arc::into_inner(job.files))
            .and_then(OnceLock::into_inner)
            .map(|files| {
                let files = files?.into_iter().map(|(name, file)| {
                    let ReturnedFile { written, bytes, .. } = file;
                    (name, FinishedFile { written, bytes })
                });
                Ok(files.collect())
            });
        Settled { id, answer, files }
    }
}

pub(super) struct RemoteJobs {
    control: Arc<Control>,
    background: bool,
    tree: TreeContext,
    definitions: Definitions,
    started: Mutex<BTreeMap<JobId, (JobCompletion, Weak<ReturnedFiles>)>>,
    results: Mutex<BTreeMap<JobId, Arc<JobResult>>>,
}

impl RemoteJobs {
    pub(super) fn new(
        control: Arc<Control>,
        background: bool,
        tree: TreeContext,
        definitions: Definitions,
    ) -> Self {
        Self {
            control,
            background,
            tree,
            definitions,
            started: Mutex::new("shell.script_process.started", BTreeMap::new()),
            results: Mutex::new("shell.script_process.results", BTreeMap::new()),
        }
    }

    fn ask<T: DeserializeOwned>(&self, ask: &Ask, spool: Option<&File>) -> Result<T, JobRefusal> {
        let unserved = |cause: String| {
            dekopon_core::warn_event!(
                event: "shell_job_request_unserved",
                class: "unserved",
                error = cause
            );
            JobRefusal::Unserved
        };
        let (file, bytes) = written(ask).map_err(|error| unserved(error_chain(&error)))?;
        let maximum = self.tree.limits().max_value_bytes;
        if bytes > most_bytes(maximum) {
            return Err(LimitExceeded::ValueBytes { maximum }.into());
        }
        match self.control.jobs(bytes, &file, spool) {
            Ok((Served::File { bytes }, Some(answer))) => {
                read(File::from(answer), bytes).map_err(|error| unserved(error_chain(&error)))
            }
            Ok((Served::File { .. }, None)) => Err(unserved("the answer had no file".to_owned())),
            Ok((Served::Limit(limit), _)) => Err(limit.into()),
            Ok((Served::Failed(cause), _)) => Err(unserved(cause)),
            Err(error) => Err(unserved(error_chain(&error))),
        }
    }

    fn settle(&self, settled: Settled) -> Result<JobWait, JobRefusal> {
        let Settled { id, answer, files } = settled;
        let started = self.started.lock().get(&id).cloned();
        if let Some((completion, held)) = started {
            if let (Some(files), Some(held)) = (files, held.upgrade()) {
                held.get_or_init(|| self.charged(files?));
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

    fn charged(&self, files: BTreeMap<String, FinishedFile>) -> Result<Files, LimitExceeded> {
        let charged = files.into_iter().map(|(name, file)| {
            let charge = self.tree.retain(file.bytes.held())?;
            let FinishedFile { written, bytes } = file;
            let file = ReturnedFile {
                written,
                bytes,
                charge,
            };
            Ok((name, file))
        });
        charged.collect()
    }
}

impl JobControl for RemoteJobs {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        if !self.background {
            return Err(JobRefusal::Full { maximum: 0 });
        }
        let functions = seed
            .scope
            .functions
            .iter()
            .map(|(name, body)| Some((name.clone(), self.definitions.function_number(body)?)))
            .collect::<Option<_>>();
        let statement = self.definitions.job_number(&seed.statement);
        let (Some(functions), Some(statement)) = (functions, statement) else {
            return Err(JobRefusal::Unserved);
        };
        let ask = Ask::Start {
            statement,
            text: seed.text,
            functions,
            variables: seed.scope.variables,
        };
        let id = self.ask::<Result<JobId, JobRefusal>>(&ask, None)??;
        self.started
            .lock()
            .insert(id, (seed.completion, seed.scope.files));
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
            Err(error) => tracing::debug!(cause = %error, "shell.jobs.unrefreshed"),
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

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.ask::<Result<(), JobRefusal>>(&Ask::Kill(id), None)?
    }
}
