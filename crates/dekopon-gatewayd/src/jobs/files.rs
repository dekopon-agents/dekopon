use std::{io, time::SystemTime};

use dekopon_agent::memory::{Item, TurnLine, TurnObserver};
use dekopon_shell::limits::{JobPrint, JobTranscript};
use serde::{Deserialize, Serialize};

use super::*;
use crate::{
    children::{HelperId, Histories},
    session::Folder,
    store::{
        AnchorRow, CameDue, Durability, DurableStore, Owed, Running, StoreFailed, Write, millis,
    },
    wake::SlackRoom,
};

const DAY: Duration = Duration::from_secs(86400);

#[derive(Serialize, Deserialize)]
struct Record {
    id: JobId,
    anchor: AnchorRow,
    room: SlackRoom,
    script: Arc<str>,
    began: SystemTime,
    limit: Duration,
    output: JobTranscript,
    helper: bool,
    #[serde(default)]
    helpers: Vec<(HelperId, dekopon_process::SubagentSummary)>,
}

#[derive(Serialize, Deserialize)]
enum Line {
    Helper(HelperId, dekopon_process::SubagentSummary),
    FailurePosted,
    Printed(JobPrint),
    Step(JobPrint),
    End {
        after: Duration,
        result: Arc<JobResult>,
    },
    Pending {
        report: JobId,
        due: CameDue,
        owed: Owed,
    },
}

struct Writer {
    record: Record,
    appended: usize,
}

#[derive(Default)]
struct State {
    writer: Option<Writer>,
    waited: Vec<JobId>,
    failure_posted: bool,
}

pub(crate) struct JobFile {
    pub(crate) id: JobId,
    pub(super) script_head: String,
    cut_after: Option<Duration>,
    failure_line: Option<String>,
    helpers: Vec<HelperId>,
    log: Running,
    state: Mutex<State>,
}

fn failed(operation: &'static str, error: &io::Error) {
    dekopon_core::warn_event!(
        event: "gateway_job_file_failed",
        class: error.kind(),
        error: error,
        operation = operation
    );
}

impl JobFile {
    pub(super) fn start(
        folder: &Folder,
        id: JobId,
        anchor: &Anchor,
        (text, progress): (&Arc<str>, &JobProgress),
        limit: Duration,
    ) -> Result<Option<Arc<Self>>, JobRefusal> {
        let Some(store) = &folder.store else {
            return Ok(None);
        };
        if anchor.durability() == Durability::Memory {
            return Ok(None);
        }
        let record = Record {
            id,
            anchor: anchor.row(),
            room: anchor.room(),
            script: Arc::clone(text),
            began: SystemTime::now(),
            limit,
            output: progress.transcript(),
            helper: false,
            helpers: Vec::new(),
        };
        let log = store.running(format!("job-{id}.jsonl"));
        log.write(Write::Step, |rows| rows.start(&record))
            .map_err(|StoreFailed| JobRefusal::Unserved)?;
        Ok(Some(Arc::new(Self {
            id,
            script_head: prefix(text),
            cut_after: None,
            failure_line: None,
            helpers: Vec::new(),
            log,
            state: Mutex::new(
                "job.file",
                State {
                    writer: Some(Writer {
                        record,
                        appended: 0,
                    }),
                    ..State::default()
                },
            ),
        })))
    }

    pub(crate) fn helper(&self, id: HelperId, note: dekopon_process::SubagentSummary) {
        self.write(Line::Helper(id, note));
    }

    pub(super) fn print(&self, print: JobPrint) {
        self.write(Line::Printed(print));
    }

    fn write(&self, line: Line) {
        let mut current = self.state.lock();
        let Some(writer) = current.writer.as_mut() else {
            return;
        };
        let kind = match line {
            Line::Printed(_) => Write::Output,
            Line::Helper(..)
            | Line::Step(_)
            | Line::End { .. }
            | Line::Pending { .. }
            | Line::FailurePosted => Write::Step,
        };
        writer.record.add(&line);
        self.log
            .write(kind, |rows| {
                writer.appended += rows.append(&line)?;
                if writer.appended > writer.record.output.capacity().max(64 * 1024) {
                    rows.remove()?;
                    rows.start(&writer.record)?;
                    writer.appended = 0;
                }
                Ok(())
            })
            .unwrap_or(());
    }

    pub(super) fn end(&self, result: &JobResult, after: Duration) {
        let Some(writer) = self.state.lock().writer.take() else {
            return;
        };
        let mut result = result.clone();
        if result.outcome == JobOutcome::Interrupted || writer.record.helper {
            result.output = writer.record.output.output("gateway restarted");
        }
        result.assets.clear();
        self.log.append(&Line::End {
            result: Arc::new(result),
            after,
        });
    }

    pub(crate) fn failure_posted(&self) -> bool {
        self.state.lock().failure_posted
    }

    pub(crate) fn mark_failure_posted(&self) {
        if std::mem::replace(&mut self.state.lock().failure_posted, true) {
            return;
        }
        self.log.append(&Line::FailurePosted);
    }

    pub(crate) fn pending(&self, report: JobId, due: CameDue, owed: &Owed) {
        self.log.append(&Line::Pending {
            report,
            due,
            owed: owed.clone(),
        });
    }

    pub(super) fn waited_for(&self, child: &Self) {
        let mut state = self.state.lock();
        if state.writer.is_some() {
            state.waited.push(child.id);
            state.waited.append(&mut child.state.lock().waited);
        } else {
            drop(state);
            child.remove();
        }
    }

    pub(crate) fn ids(&self, ids: &mut Vec<JobId>) {
        ids.push(self.id);
        ids.extend_from_slice(&self.state.lock().waited);
    }

    pub(crate) fn retire(store: &Arc<DurableStore>, id: JobId) {
        store.running(format!("job-{id}.jsonl")).remove();
    }

    pub(crate) fn remove(&self) {
        let state = std::mem::take(&mut *self.state.lock());
        for id in state.waited {
            Self::retire(&self.log.store, id);
        }
        self.log.remove();
    }
}

impl Record {
    fn add(&mut self, line: &Line) {
        match line {
            Line::Helper(id, note) => {
                if !self.helpers.iter().any(|(known, _)| id == known) {
                    self.helpers.push((*id, note.clone()));
                }
            }
            Line::Step(print) => {
                self.helper = true;
                self.output.push(print);
            }
            Line::Printed(print) => self.output.push(print),
            Line::End { .. } | Line::Pending { .. } | Line::FailurePosted => {}
        }
    }
}

struct Recovered {
    record: Record,
    file: Arc<JobFile>,
    after: Duration,
    result: Arc<JobResult>,
    due: CameDue,
    owed: Owed,
    post: Option<JobId>,
}

impl Recovered {
    fn read(
        log: Running,
        id: JobId,
        now: SystemTime,
        histories: &Histories,
    ) -> io::Result<Option<Self>> {
        let (written, lines) = match log.read() {
            Ok(read) => read,
            Err(StoreFailed) => return Ok(None),
        };
        let mut lines = lines.into_iter();
        let mut record: Record =
            serde_json::from_slice(&lines.next().ok_or(io::ErrorKind::InvalidData)?)?;
        if record.id != id {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut end = None;
        let mut due = CameDue::at(now);
        let mut owed = Owed::Turn;
        let mut post = None;
        let mut failure_posted = false;
        for bytes in lines {
            let line = match serde_json::from_slice(&bytes) {
                Ok(line) => line,
                Err(error) => {
                    failed("read", &error.into());
                    continue;
                }
            };
            match line {
                Line::FailurePosted => failure_posted = true,
                Line::End { after, mut result } => {
                    let restored: std::collections::BTreeSet<_> = record
                        .helpers
                        .iter()
                        .filter(|(id, _)| histories.restart_state(*id).is_some())
                        .map(|(_, note)| &note.details.id)
                        .collect();
                    for run in &mut Arc::make_mut(&mut result).subagents {
                        if run.report.is_some()
                            && run.details.unavailable.is_none()
                            && !restored.contains(&run.details.id)
                        {
                            run.details.unavailable = Some("the gateway restarted".to_owned());
                        }
                    }
                    due.at_ms = millis(
                        record
                            .began
                            .checked_add(after)
                            .ok_or(io::ErrorKind::InvalidData)?,
                    );
                    end = Some((after, result));
                }
                Line::Pending {
                    report,
                    due: at,
                    owed: pending,
                } => {
                    due = at;
                    post = match pending {
                        Owed::Turn => None,
                        Owed::Post(_) | Owed::Finding(_) => Some(report),
                    };
                    owed = pending;
                }
                Line::Helper(..) | Line::Step(_) | Line::Printed(_) => record.add(&line),
            }
        }
        let interrupted = end.is_none();
        let (after, result) = end.unwrap_or_else(|| {
            let after = now
                .duration_since(record.began)
                .unwrap_or_default()
                .min(record.limit);
            let result = Arc::new(JobResult {
                failed_commands: Default::default(),
                subagents: record
                    .helpers
                    .iter()
                    .map(|(_, note)| note.clone())
                    .collect(),
                outcome: JobOutcome::Interrupted,
                exit: ExitCode::CANCELLED,
                output: record.output.output("gateway restarted"),
                assets: Vec::new(),
                asset_errors: Vec::new(),
            });
            (after, result)
        });
        let file = Arc::new(JobFile {
            id,
            log,
            script_head: prefix(&record.script),
            failure_line: result.failed_commands.line(),
            helpers: record.helpers.iter().map(|(id, _)| *id).collect(),
            cut_after: (result.outcome == JobOutcome::Interrupted).then_some(after),
            state: Mutex::new(
                "job.file",
                State {
                    failure_posted,
                    ..State::default()
                },
            ),
        });
        if result.outcome == JobOutcome::Interrupted {
            let at = record
                .began
                .checked_add(after)
                .ok_or(io::ErrorKind::InvalidData)?;
            if now.duration_since(written.min(at)).unwrap_or_default() >= DAY {
                file.remove();
                return Ok(None);
            }
        }
        if interrupted {
            file.log.append(&Line::End {
                after,
                result: Arc::clone(&result),
            });
        }
        Ok(Some(Self {
            record,
            file,
            after,
            result,
            due,
            owed,
            post,
        }))
    }
}

impl Jobs {
    pub(crate) fn file_for(&self, id: JobId) -> Option<Arc<JobFile>> {
        self.table
            .lock()
            .rows
            .iter()
            .find(|row| row.id == id)?
            .file
            .clone()
    }

    pub(crate) fn steps(&self, caller: Caller) -> Option<TurnObserver> {
        let file = self.file_for(caller.subagent()?.job())?;
        Some(Arc::new(move |line| {
            let text = match line {
                TurnLine::Item {
                    item: Item::Assistant(words),
                    ..
                } => format!("{}\n", words.text()),
                TurnLine::Item {
                    item: Item::Exchange(step),
                    script_output: Some(output),
                } => {
                    let result = dekopon_core::bounded_display(&output);
                    format!("{}\n{}\n", step.call.arguments.text(), result.text())
                }
                TurnLine::Began { .. }
                | TurnLine::Item { .. }
                | TurnLine::Instruction(_)
                | TurnLine::Script(_)
                | TurnLine::Interrupted
                | TurnLine::Model(_)
                | TurnLine::RecordRead(_)
                | TurnLine::Forgot => return,
            };
            file.write(Line::Step(JobPrint::bytes(text.into_bytes())));
        }))
    }

    pub(crate) async fn recover(
        self: &Arc<Self>,
        histories: Histories,
        routes: Arc<crate::routes::RoutingTable>,
        paired: BTreeMap<JobId, dekopon_agent::wake::WakeId>,
    ) -> Vec<crate::wake::JobNotice> {
        if self.folder.store.is_none() {
            return Vec::new();
        }
        let jobs = Arc::clone(self);
        match dekopon_concurrency::offload(move || {
            jobs.read_files(&routes, SystemTime::now(), &paired, &histories)
        })
        .await
        {
            Ok(reports) => reports,
            Err(error) => {
                dekopon_core::warn_event!(event: "gateway_jobs_unread", class: dekopon_core::TaskOutcome::from(error).category());
                Vec::new()
            }
        }
    }

    pub(super) fn read_files(
        &self,
        routes: &crate::routes::RoutingTable,
        now: SystemTime,
        paired: &BTreeMap<JobId, dekopon_agent::wake::WakeId>,
        histories: &Histories,
    ) -> Vec<crate::wake::JobNotice> {
        let (Some(durable), Some(store)) = (&self.folder.store, &self.ended_jobs) else {
            return Vec::new();
        };
        let mut found = BTreeMap::new();
        for name in durable.names("job-*.jsonl") {
            let Some(number) = name
                .strip_prefix("job-")
                .and_then(|n| n.strip_suffix(".jsonl"))
            else {
                continue;
            };
            let Ok(number) = number.parse::<u64>() else {
                continue;
            };
            let id = JobId::new(number);
            let mut table = self.table.lock();
            table.next = table.next.max(number.saturating_add(1));
            if table.rows.iter().any(|row| row.id == id) {
                continue;
            }
            drop(table);
            match Recovered::read(durable.running(name), id, now, histories) {
                Ok(Some(job)) => {
                    found.insert(id, job);
                }
                Ok(None) => {}
                Err(error) => failed("read", &error),
            }
        }
        let mut groups = BTreeMap::new();
        for (id, job) in found {
            let Some(anchor) = Anchor::restored(job.record.anchor.clone()) else {
                continue;
            };
            let anchor = anchor.in_room(job.record.room, None);
            let Some(route) = routes
                .route_for_anchor(&anchor)
                .filter(|route| route.stores_memory())
            else {
                continue;
            };
            let message = anchor.job_inbound(id, String::new(), None);
            let owner = JobOwner::of(&message);
            let Some(anchor) = Anchor::for_job(&message, route) else {
                continue;
            };
            let now_live = Instant::now();
            let mut table = self.table.lock();
            let row = table.insert(
                (id, Arc::clone(&job.record.script)),
                (owner.clone(), now_live),
                &anchor,
                now_live,
                RowState::Finished {
                    result: Arc::clone(&job.result),
                    scope: None,
                    ended: now_live,
                },
            );
            row.recovered = Some(job.after);
            row.file = Some(Arc::clone(&job.file));
            drop(table);
            groups
                .entry((
                    owner.transport,
                    owner.conversation,
                    owner.subject,
                    job.post,
                    paired.get(&id).copied(),
                ))
                .or_insert_with(|| (anchor, Vec::new()))
                .1
                .push(job);
        }
        groups
            .into_iter()
            .filter_map(|((.., wake), (anchor, jobs))| {
                let first = jobs.first()?;
                let due = jobs
                    .iter()
                    .find(|job| job.due.waited.is_some())
                    .unwrap_or(first)
                    .due;
                let report = FinishedJob {
                    id: first.record.id,
                    anchor,
                    announcement: Announcement::Restart(now, histories.clone()),
                    trace: None,
                    ended: due.time(),
                    withdrawal: Withdrawal::default(),
                    turn_received_at: Instant::now(),
                    invitation: None,
                    files: jobs.iter().map(|job| Arc::clone(&job.file)).collect(),
                };
                let notice = store.hold_report(report, due, first.owed.clone());
                if wake.is_some() {
                    notice.ticket.park();
                    None
                } else {
                    Some(notice)
                }
            })
            .collect()
    }
}

pub(super) fn notice(now: SystemTime, jobs: &[Arc<JobFile>], histories: &Histories) -> String {
    let cut = jobs.iter().filter(|job| job.cut_after.is_some()).count();
    let ended = jobs.len() - cut;
    let was = if cut == 1 { "was" } else { "were" };
    let at = humantime::format_rfc3339_seconds(now);
    let mut text = format!(
        "[gateway: dekopon restarted at {at}. Of the jobs you had started in this chat, {cut} {was} cut and {ended} had ended without your seeing it. Nothing was run again.\n"
    );
    for job in jobs {
        let id = job.id;
        if let Some(after) = job.cut_after {
            text.push_str(&format!("job {id}, cut after {} s: `jobs --result {id}` has its script and what it had printed\n", after.as_secs()));
            for id in &job.helpers {
                text.push_str(&histories.restart_note(*id));
                text.push('\n');
            }
        } else {
            text.push_str(&format!(
                "job {id}, ended before that: `jobs --result {id}`\n"
            ));
        }
        if let Some(line) = &job.failure_line {
            text.push_str(line);
            text.push('\n');
        }
    }
    text.push_str("Read them, then start again what's missing.]");
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_keeps_prints_drained_after_cancellation() {
        let directory = crate::tests::temporary();
        let folder = Folder::new(Some(crate::tests::durable_store(directory.path())));
        let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(4)).with_folder(folder, None));
        let (anchor, message) = super::super::tests::asked(crate::children::tests::SUBJECT);
        let admitted = jobs
            .admit(
                (JobOwner::of(&message), Instant::now()),
                anchor,
                None,
                Arc::from("build"),
                &dekopon_test_support::shell_threads(),
            )
            .unwrap();
        let file = admitted.run.file.clone().unwrap();
        file.print(JobPrint::bytes(b"first ".to_vec()));
        jobs.seal();
        file.print(JobPrint::bytes(b"last".to_vec()));
        drop(admitted);
        let job = Recovered::read(
            file.log.clone(),
            JobId::new(1),
            SystemTime::now(),
            &Histories::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(job.result.outcome, JobOutcome::Interrupted);
        assert_eq!(job.result.output.fit(|_| true).unwrap().0, "first last");
    }

    #[test]
    fn an_exit_already_returned_when_shutdown_seals_the_table_stays_finished() {
        let directory = crate::tests::temporary();
        let folder = Folder::new(Some(crate::tests::durable_store(directory.path())));
        let jobs = Arc::new(Jobs::new(1, crate::threads::Owner::new(4)).with_folder(folder, None));
        let (anchor, message) = super::super::tests::asked(crate::children::tests::SUBJECT);
        let admitted = jobs
            .admit(
                (JobOwner::of(&message), Instant::now()),
                anchor,
                None,
                Arc::from("build"),
                &dekopon_test_support::shell_threads(),
            )
            .unwrap();
        let done = Ended {
            failed_commands: super::super::tests::failed_search(),
            subagents: vec![dekopon_process::SubagentSummary {
                details: dekopon_process::SubagentDetails {
                    id: "s7".into(),
                    model: "reviewer".into(),
                    task: "check".into(),
                    remaining: None,
                    unread: 0,
                    unavailable: None,
                },
                run: 2,
                one_shot: None,
                report: Some(dekopon_process::SubagentReport::Interrupted(
                    "out of steps · reviewer high · 20 s · 10 tokens".into(),
                )),
            }],
            exit: ExitCode::SUCCESS,
            ending: Ending::Ran {
                expired: false,
                script: SpanOutcome::Succeeded,
            },
            ..Ended::abandoned("done")
        };
        let file = admitted.run.file.clone().unwrap();
        jobs.seal();
        admitted.run.finish(done);
        let line = "[failed, script continued: gh exit 3]";
        for _ in 0..2 {
            let now = SystemTime::now();
            let job = Recovered::read(file.log.clone(), file.id, now, &Histories::default())
                .unwrap()
                .unwrap();
            assert_eq!(
                job.result.subagents[0].to_string(),
                "[s7 out of steps · reviewer high · 20 s · 10 tokens · cannot continue: the gateway restarted]"
            );
            assert_eq!(job.result.outcome, JobOutcome::Succeeded);
            assert_eq!(job.result.output.fit(|_| true).unwrap().0, "done");
            assert_eq!(job.result.failed_commands.line().as_deref(), Some(line));
            let text = notice(now, &[job.file], &Histories::default());
            assert!(
                text.contains(&format!(
                    "job 1, ended before that: `jobs --result 1`\n{line}\n"
                )),
                "{text}"
            );
            assert_eq!(text.matches(line).count(), 1);
        }
    }

    #[test]
    fn a_completed_job_without_subagent_metadata_keeps_its_exit_output_and_receipt() {
        let directory = crate::tests::temporary();
        let folder = Folder::new(Some(crate::tests::durable_store(directory.path())));
        let (anchor, _) = super::super::tests::asked(crate::children::tests::SUBJECT);
        let id = JobId::new(1);
        let file = JobFile::start(
            &folder,
            id,
            &anchor,
            (&Arc::from("build"), &JobProgress::default()),
            Duration::from_secs(60),
        )
        .unwrap()
        .unwrap();
        let path = file.log.clone();
        drop(file);
        path.append(&serde_json::json!({"End": {
            "after": {"secs": 7, "nanos": 0},
            "result": {
                "outcome": "Succeeded", "exit": 0, "assets": [], "asset_errors": [],
                "output": {
                    "text": {"Inline": ["done", null]}, "channels": "Combined",
                    "receipt": {"bytes": 4, "lines": 1, "copy": {"Whole": {"id": "sample"}}}
                }
            }
        }}));
        let job = Recovered::read(path, id, SystemTime::now(), &Histories::default())
            .unwrap()
            .unwrap();
        assert_eq!(job.result.outcome, JobOutcome::Succeeded);
        assert_eq!(job.result.exit, ExitCode::SUCCESS);
        assert_eq!(job.after, Duration::from_secs(7));
        assert_eq!(job.file.cut_after, None);
        assert_eq!(
            job.result.output.receipt.copy,
            CopyStatus::Whole {
                id: "sample".into()
            }
        );
        assert_eq!(job.result.output.fit(|_| true).unwrap().0, "done");
        assert!(job.result.subagents.is_empty());
        assert_eq!(job.result.failed_commands.line(), None);
        assert!(
            serde_json::to_value(job.result)
                .unwrap()
                .get("failed_commands")
                .is_none()
        );
    }

    #[test]
    fn ten_thousand_prints_wait_for_the_disk_as_often_as_ten() {
        use crate::store::{DurableSettings, SyncMode};
        for count in [10, 10_000] {
            let directory = crate::tests::temporary();
            let store = DurableStore::acquire(&DurableSettings {
                path: directory.path().join("state.sqlite"),
                sync: SyncMode::Full,
            })
            .unwrap()
            .store;
            let (anchor, _) = super::super::tests::asked(crate::children::tests::SUBJECT);
            let file = JobFile::start(
                &Folder::new(Some(Arc::clone(&store))),
                JobId::new(1),
                &anchor,
                (&Arc::from("build"), &JobProgress::default()),
                Duration::from_secs(60),
            )
            .unwrap()
            .unwrap();
            for _ in 0..count {
                file.print(JobPrint::bytes(b"still running\n".to_vec()));
            }
            let job = Recovered::read(
                file.log.clone(),
                file.id,
                SystemTime::now(),
                &Histories::default(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(job.result.output.receipt.bytes, count * 14);
            file.remove();
            assert_eq!(store.waiting.load(std::sync::atomic::Ordering::Relaxed), 3);
        }
    }

    #[test]
    fn a_cut_job_keeps_its_output_window_and_elapsed_time_across_restarts() {
        let directory = crate::tests::temporary();
        let folder = Folder::new(Some(crate::tests::durable_store(directory.path())));
        let (anchor, _) = super::super::tests::asked(crate::children::tests::SUBJECT);
        let id = JobId::new(1);
        let file = JobFile::start(
            &folder,
            id,
            &anchor,
            (&Arc::from("build"), &JobProgress::default()),
            Duration::from_secs(60),
        )
        .unwrap()
        .unwrap();
        file.helper(
            HelperId(7),
            dekopon_process::SubagentSummary {
                run: 0,
                one_shot: None,
                report: None,
                details: dekopon_process::SubagentDetails {
                    id: "s7".into(),
                    task: "read".into(),
                    model: "reader".into(),
                    remaining: None,
                    unread: 0,
                    unavailable: None,
                },
            },
        );
        file.print(JobPrint::bytes(b"first\n".to_vec()));
        for _ in 0..64 {
            file.print(JobPrint::bytes(vec![b'x'; 16_384]));
        }
        file.print(JobPrint::bytes(b"\nlast\n".to_vec()));
        let path = file.log.clone();
        drop(file);
        assert!(path.read().unwrap().1.iter().map(Vec::len).sum::<usize>() < 1_048_576);
        let now = SystemTime::now();
        let first = Recovered::read(path.clone(), id, now, &Histories::default())
            .unwrap()
            .unwrap();
        let next = Recovered::read(
            path,
            id,
            now + Duration::from_secs(30),
            &Histories::default(),
        )
        .unwrap()
        .unwrap();
        for job in [&first, &next] {
            assert_eq!(job.result.subagents[0].details.id, "s7");
            let report = notice(now, std::slice::from_ref(&job.file), &Histories::default());
            assert_eq!(report.matches("s7 has no saved history").count(), 1);
        }
        assert_eq!(first.after, next.after);
        assert_eq!(first.result, next.result);
        assert_eq!(first.result.output.receipt.bytes, 1_048_588);
        let (text, truncated) = first.result.output.fit(|_| true).unwrap();
        assert!(truncated);
        assert!(text.contains("first\n"));
        assert!(text.contains("\nlast\n"));
    }
}
