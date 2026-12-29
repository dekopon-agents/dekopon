use super::*;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Completion(u64);

enum Failure {
    Command(String, ExitCode),
    Foreground(Vec<Entry>),
    Read(JobId, FailedCommands),
    Exit(JobId, ExitCode),
}

#[derive(Default)]
pub(crate) struct Failures {
    pub(crate) fatal: Option<dekopon_core::SpanOutcome>,
    pub(super) previous: Option<Completion>,
    pub(super) current: Option<Completion>,
    calls: BTreeMap<Completion, Failure>,
    tested_jobs: BTreeSet<JobId>,
}

impl Failures {
    fn insert(&mut self, failure: Failure) -> Completion {
        static NEXT: atomic::AtomicU64 = atomic::AtomicU64::new(0);
        let id = Completion(NEXT.fetch_add(1, atomic::Ordering::Relaxed));
        self.calls.insert(id, failure);
        id
    }

    pub(super) fn record(&mut self, word: &str, status: ExitCode) {
        self.current = Some(self.insert(Failure::Command(word.to_owned(), status)));
    }

    pub(super) fn foreground(&mut self, failures: Vec<Entry>) {
        if !failures.is_empty() {
            self.insert(Failure::Foreground(failures));
        }
    }

    pub(crate) fn read(&mut self, id: JobId, result: &crate::JobResult) {
        if !result.failed_commands.is_empty() {
            self.insert(Failure::Read(id, result.failed_commands.clone()));
        }
    }

    pub(crate) fn waited(&mut self, id: JobId, result: &crate::JobResult) {
        self.read(id, result);
        self.current =
            (result.exit != ExitCode::SUCCESS).then(|| self.insert(Failure::Exit(id, result.exit)));
    }

    pub(crate) fn discard_status(&mut self) {
        self.current = None;
    }

    pub(super) fn tested(&mut self) {
        self.previous = None;
        if let Some(id) = self.current.take()
            && let Some(Failure::Exit(job, _)) = self.calls.remove(&id)
        {
            self.tested_jobs.insert(job);
        }
    }

    pub(super) fn join(&mut self, stage: &mut Self) {
        self.calls.extend(std::mem::take(&mut stage.calls));
        self.tested_jobs.append(&mut stage.tested_jobs);
    }

    pub(super) fn finish(self) -> ScriptFailures {
        let mut continued = CommandCounts::default();
        let mut own = CommandCounts::default();
        let mut more = 0;
        let mut read = BTreeSet::new();
        let mut exits = self.tested_jobs;
        if let Some(Failure::Exit(job, _)) = self.current.and_then(|id| self.calls.get(&id)) {
            exits.insert(*job);
        }
        for (id, failure) in self.calls {
            match failure {
                Failure::Command(word, status) => {
                    if Some(id) != self.current {
                        continued.add(word.clone(), status, 1);
                    }
                    own.add(word, status, 1);
                }
                Failure::Foreground(commands) => own.merge(commands),
                Failure::Read(job, commands) => {
                    if read.insert(job) {
                        for entry in commands.entries {
                            continued.add(
                                format!("job {job}: {}", entry.word),
                                entry.status,
                                entry.count,
                            );
                        }
                        more += commands.more;
                    }
                }
                Failure::Exit(job, status) => {
                    if exits.insert(job) {
                        continued.add(format!("job {job}"), status, 1);
                    }
                }
            }
        }
        ScriptFailures {
            commands: CommandSummary::default(),
            fatal: self.fatal,
            continued: continued.finish(more),
            own: own.entries,
        }
    }

    pub(super) fn finish_job(mut self) -> ScriptFailures {
        self.calls.retain(|_, failure| match failure {
            Failure::Command(..) => true,
            Failure::Foreground(_) | Failure::Read(..) | Failure::Exit(..) => false,
        });
        self.finish()
    }
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct ScriptFailures {
    #[serde(skip)]
    pub commands: CommandSummary,
    fatal: Option<dekopon_core::SpanOutcome>,
    pub continued: FailedCommands,
    pub(super) own: Vec<Entry>,
}

#[derive(Debug, Default)]
pub struct CommandSummary {
    pub failed: u64,
    pub exited_nonzero: u64,
    pub first: Vec<CommandError>,
}

#[derive(Debug)]
pub struct CommandError {
    pub command: String,
    pub reason: String,
    pub span_id: Option<[u8; 8]>,
}

impl CommandSummary {
    const LIMIT: usize = 3;

    pub(crate) fn ended(
        &mut self,
        span: &tracing::Span,
        mut command: String,
        arguments: Option<String>,
        status: u64,
        error: Option<String>,
    ) {
        if matches!(status, 0 | 130 | 141) {
            return;
        }
        let Some(reason) = error else {
            self.exited_nonzero += 1;
            return;
        };
        self.failed += 1;
        if self.first.len() < Self::LIMIT {
            if let Some(arguments) = arguments {
                match serde_json::from_str::<Vec<String>>(&arguments) {
                    Ok(args) => {
                        for arg in args {
                            command.push(' ');
                            command.push_str(&arg);
                        }
                    }
                    Err(error) => {
                        tracing::debug!(%error, "shell.command.arguments.cut");
                        command.push(' ');
                        command.push_str(&arguments);
                    }
                }
            }
            self.first.push(CommandError {
                command,
                reason,
                span_id: dekopon_telemetry::span_trace_context(span).map(|parts| parts.span_id),
            });
        }
    }

    pub fn append(&mut self, other: Self) {
        self.failed += other.failed;
        self.exited_nonzero += other.exited_nonzero;
        self.first.extend(
            other
                .first
                .into_iter()
                .take(Self::LIMIT.saturating_sub(self.first.len())),
        );
    }
}

impl ScriptFailures {
    pub(crate) fn span_outcome(&self, exit: ExitCode) -> dekopon_core::SpanOutcome {
        self.fatal.unwrap_or_else(|| exit.span_outcome())
    }

    pub(crate) fn stopped(fatal: &FatalError) -> Self {
        Self {
            fatal: Some(telemetry::fatal_ending(fatal).0),
            ..Default::default()
        }
    }

    pub fn line(&self) -> Option<String> {
        self.continued.line()
    }
}

#[derive(Default)]
pub struct CommandCounts {
    positions: BTreeMap<(String, ExitCode), usize>,
    entries: Vec<Entry>,
}

impl CommandCounts {
    fn add(&mut self, word: String, status: ExitCode, count: usize) {
        let next = self.positions.len();
        let index = *self.positions.entry((word.clone(), status)).or_insert(next);
        if let Some(entry) = self.entries.get_mut(index) {
            entry.count += count;
        } else {
            self.entries.push(Entry {
                word,
                status,
                count,
            });
        }
    }

    fn merge(&mut self, commands: Vec<Entry>) {
        for entry in commands {
            self.add(entry.word, entry.status, entry.count);
        }
    }

    pub fn collect(&mut self, script: &mut ScriptFailures) {
        self.merge(std::mem::take(&mut script.own));
    }

    fn finish(mut self, more: usize) -> FailedCommands {
        let more = more + self.entries.len().saturating_sub(FailedCommands::LIMIT);
        self.entries.truncate(FailedCommands::LIMIT);
        FailedCommands {
            entries: self.entries,
            more,
        }
    }

    pub fn summary(&self) -> Option<String> {
        summary(&self.entries, 0)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Entry {
    word: String,
    status: ExitCode,
    count: usize,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct FailedCommands {
    entries: Vec<Entry>,
    more: usize,
}

impl FailedCommands {
    const LIMIT: usize = 8;
    const PREFIX: &str = "[failed, script continued: ";

    pub fn shorten_result(
        text: &str,
        room: usize,
        cut: impl FnOnce(&str, usize) -> String,
    ) -> String {
        if text.len() > room
            && let Some(start) = text.rfind(Self::PREFIX)
            && let Some(body) = text[..start].strip_suffix('\n')
            && let Some((line, rest)) = text[start..].split_once('\n')
            && line.ends_with(']')
            && (rest.starts_with("[exit code: ") || rest.starts_with("[incomplete: "))
            && text.len() - start <= room
        {
            let tail = &text[start..];
            let mut shown = cut(body, room.saturating_sub(tail.len() + 1));
            if !shown.is_empty() {
                shown.push('\n');
            }
            shown.push_str(tail);
            return shown;
        }
        cut(text, room)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn line(&self) -> Option<String> {
        summary(&self.entries, self.more).map(|items| format!("{}{items}]", Self::PREFIX))
    }
}

fn summary(commands: &[Entry], more: usize) -> Option<String> {
    if commands.is_empty() {
        return None;
    }
    let mut entries = Vec::new();
    for entry in commands.iter().take(FailedCommands::LIMIT) {
        let mut item = format!("{} exit {}", entry.word, entry.status);
        if entry.count > 1 {
            item.push_str(&format!(" ×{}", entry.count));
        }
        entries.push(item);
    }
    let more = more + (commands.len() - entries.len());
    if more > 0 {
        entries.push(format!("and {more} more"));
    }
    Some(entries.join(", "))
}
