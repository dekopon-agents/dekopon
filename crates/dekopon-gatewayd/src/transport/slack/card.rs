use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::Duration,
};

use dekopon_agent::{CommandWord, ProgressEvent, ProgressNote, StepCommand, StepOutcome};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::plan::Plan;
use crate::children::HelperId;
use crate::progress::{HelperProgress, ProgressDetail, retry_line, step_count};

const MAX_FAILURES: usize = 10;
const MAX_WORDS_CHARS: usize = 80;

#[derive(Clone, Debug)]
enum Words {
    Said(String),
    Written(StepCommand),
    Command(CommandWord),
    Script,
}

impl Words {
    fn said(note: &ProgressNote) -> Self {
        Self::Said(Self::shorten(note))
    }

    fn shorten(note: &ProgressNote) -> String {
        let words = note.as_str();
        if words.chars().count() <= MAX_WORDS_CHARS {
            return words.to_owned();
        }
        let kept: String = words.chars().take(MAX_WORDS_CHARS - 1).collect();
        format!("{}…", kept.trim_end())
    }

    fn text(&self) -> String {
        match self {
            Self::Said(words) => words.clone(),
            Self::Written(command) => command.as_str().to_owned(),
            Self::Command(word) => format!("Running {}", word.as_str()),
            Self::Script => "Running a script".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    Running,
    Ticked,
    CutShort,
}

impl State {
    fn status(self) -> &'static str {
        match self {
            Self::Running => "in_progress",
            Self::Ticked => "complete",
            Self::CutShort => "error",
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Failures {
    recent: VecDeque<String>,
    earlier: usize,
}

impl Failures {
    fn push(&mut self, words: String, number: usize, reason: &str) {
        if self.recent.len() == MAX_FAILURES {
            self.recent.pop_front();
            self.earlier += 1;
        }
        self.recent
            .push_back(format!("✗ {words} · step {number} · {reason}"));
    }

    fn text(&self) -> String {
        let mut lines = match self.earlier {
            0 => String::new(),
            1 => "1 earlier failed step".to_owned(),
            count => format!("{count} earlier failed steps"),
        };
        for line in &self.recent {
            if !lines.is_empty() {
                lines.push('\n');
            }
            lines.push_str(line);
        }
        lines
    }
}

#[derive(Clone, Debug)]
struct Step {
    words: Words,
    state: State,
    started: Instant,
    took: Option<Duration>,
}

impl Step {
    fn row(&self) -> String {
        let words = self.words.text();
        match (&self.words, self.took) {
            (Words::Written(_), Some(took)) => format!("{words} · {}", clock(took)),
            (Words::Written(_), None) | (Words::Said(_) | Words::Command(_) | Words::Script, _) => {
                words
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum CardStart {
    #[default]
    Step,
    Work,
    Note,
}

#[derive(Clone, Debug, Default)]
enum Inference {
    #[default]
    Idle,
    QuietUntil(Instant),
    Waiting,
}

#[derive(Clone, Debug, Default)]
enum Pickup {
    #[default]
    None,
    Pending,
    Resumed,
}

#[derive(Clone, Debug, Default)]
struct Helpers {
    running: HashMap<HelperId, u64>,
    unfinished: HashSet<HelperId>,
}

impl Helpers {
    fn title(&self, phase: Phase) -> Option<String> {
        let unfinished = self.unfinished.len();
        match phase {
            Phase::Working | Phase::Retrying(_) => {
                let mut title = format!("Helpers: {} running", self.running.len());
                if unfinished > 0 {
                    title.push_str(&format!(", {unfinished} did not finish"));
                }
                Some(title)
            }
            Phase::Finished | Phase::Stopped | Phase::Interrupted => {
                (unfinished > 0).then(|| format!("Helpers: {unfinished} did not finish"))
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Steps {
    start: CardStart,
    detail: ProgressDetail,
    latest: Option<Step>,
    failures: Failures,
    count: usize,
    checklist: Option<Plan>,
    failed: bool,
    remark: Option<String>,
    inference: Inference,
    switched: Option<String>,
    pickup: Pickup,
    helpers: Option<Helpers>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Phase {
    Working,
    Retrying(Instant),
    Finished,
    Stopped,
    Interrupted,
}

impl Steps {
    pub(crate) fn new(detail: ProgressDetail, start: CardStart, resumes: bool) -> Self {
        Self {
            start,
            detail,
            pickup: if resumes {
                Pickup::Pending
            } else {
                Pickup::None
            },
            ..Self::default()
        }
    }

    pub(crate) fn helper(&mut self, (id, run): (HelperId, u64), progress: HelperProgress) -> bool {
        let helpers = self.helpers.get_or_insert_default();
        match progress {
            HelperProgress::Started => {
                helpers.unfinished.remove(&id);
                helpers.running.insert(id, run);
            }
            HelperProgress::Ended | HelperProgress::Unfinished => {
                if helpers.running.get(&id) != Some(&run) {
                    return false;
                }
                helpers.running.remove(&id);
                if let HelperProgress::Unfinished = progress {
                    helpers.unfinished.insert(id);
                }
            }
        }
        true
    }

    pub(crate) fn admitted(&mut self, switch: Option<String>) {
        self.switched = switch;
        if matches!(self.pickup, Pickup::Pending) {
            self.pickup = Pickup::Resumed;
        }
        self.model_activity();
    }

    pub(crate) fn end_attempt(&mut self) -> bool {
        let waiting = matches!(self.inference, Inference::Waiting);
        self.inference = Inference::Idle;
        waiting
    }

    pub(crate) fn model_activity(&mut self) -> bool {
        let waiting = matches!(self.inference, Inference::Waiting);
        self.inference = Inference::QuietUntil(Instant::now() + Duration::from_secs(15));
        waiting
    }

    pub(crate) fn wait_at(&self) -> Option<Instant> {
        match self.inference {
            Inference::QuietUntil(at) => Some(at),
            Inference::Idle | Inference::Waiting => None,
        }
    }

    pub(crate) fn show_wait(&mut self) -> bool {
        if self.wait_at().is_some_and(|at| at <= Instant::now()) {
            self.inference = Inference::Waiting;
            return true;
        }
        false
    }

    pub(crate) fn observe(
        &mut self,
        event: &ProgressEvent,
        count: usize,
        live_answer: bool,
    ) -> bool {
        match event {
            ProgressEvent::TextDelta { .. } | ProgressEvent::RetryAnswered => {
                !matches!(self.inference, Inference::Idle) && self.model_activity()
            }
            ProgressEvent::Retrying { .. }
            | ProgressEvent::Steered { .. }
            | ProgressEvent::Answered { .. } => self.end_attempt(),
            ProgressEvent::StepStarted {
                doing,
                command,
                remark,
            } => {
                self.inference = Inference::Idle;
                self.remark = remark.as_ref().filter(|_| live_answer).map(Words::shorten);
                self.count = count;
                let words = match self.detail {
                    ProgressDetail::Detailed => {
                        command.clone().map_or(Words::Script, Words::Written)
                    }
                    ProgressDetail::Plain => doing.as_ref().map_or(Words::Script, Words::said),
                    ProgressDetail::Off => Words::Script,
                };
                self.latest = Some(Step {
                    words,
                    started: Instant::now(),
                    took: None,
                    state: State::Running,
                });
                true
            }
            ProgressEvent::StepFinished { outcome } => {
                let Some(step) = self.running() else {
                    return false;
                };
                step.took = Some(step.started.elapsed());
                let reason = match outcome {
                    StepOutcome::Finished => {
                        step.state = State::Ticked;
                        return true;
                    }
                    StepOutcome::Stopped => "stopped",
                    StepOutcome::TimedOut => "timed out",
                    StepOutcome::Refused => "refused",
                };
                step.state = State::CutShort;
                let words = step.words.text();
                self.failures.push(words, self.count, reason);
                true
            }
            ProgressEvent::ToolStarted { word, .. } => {
                self.running().is_some_and(|step| match step.words {
                    Words::Script => {
                        step.words = Words::Command(word.clone());
                        true
                    }
                    Words::Said(_) | Words::Written(_) | Words::Command(_) => false,
                })
            }
            ProgressEvent::Note { text, .. } => {
                let opening = std::mem::take(&mut self.start) == CardStart::Note;
                self.note(text) || opening
            }
            // A failure can still reach the person as an answer, which must not finish the card.
            ProgressEvent::Failed { .. }
            | ProgressEvent::Cancelled { .. }
            | ProgressEvent::Finished { .. } => {
                if let Some(checklist) = &mut self.checklist {
                    checklist.observe_end(event);
                }
                self.inference = Inference::Idle;
                self.failed |= matches!(event, ProgressEvent::Failed { .. });
                false
            }
            ProgressEvent::Started { .. }
            | ProgressEvent::ModelStep { .. }
            | ProgressEvent::ToolFinished { .. }
            | ProgressEvent::Attachment { .. }
            | ProgressEvent::KeepAlive { .. } => false,
        }
    }

    fn note(&mut self, note: &ProgressNote) -> bool {
        if note.checklist().is_none() {
            return self.running().is_some_and(|step| match step.words {
                Words::Written(_) => false,
                Words::Said(_) | Words::Command(_) | Words::Script => {
                    step.words = Words::said(note);
                    true
                }
            });
        }
        Plan::note(&mut self.checklist, note)
    }

    pub(crate) fn end_item(&mut self) {
        if let Some(checklist) = &mut self.checklist {
            checklist.end_item();
        }
    }

    pub(crate) fn unmoved(&self, note: &ProgressNote) -> Option<String> {
        Plan::unmoved(self.checklist.as_ref(), note)
    }

    fn running(&mut self) -> Option<&mut Step> {
        self.latest
            .as_mut()
            .filter(|step| step.state == State::Running)
    }

    pub(crate) fn ready(&self) -> bool {
        self.start != CardStart::Note
            && (self.latest.is_some()
                || self.checklist.is_some()
                || matches!(self.inference, Inference::Waiting)
                || (self.start == CardStart::Step
                    && (self.switched.is_some() || matches!(self.pickup, Pickup::Resumed))))
    }

    pub(crate) fn card(&self, phase: Phase) -> Card {
        let phase = match phase {
            Phase::Retrying(_) if matches!(self.inference, Inference::Waiting) => Phase::Working,
            Phase::Finished if self.failed => Phase::Stopped,
            phase @ (Phase::Working
            | Phase::Retrying(_)
            | Phase::Finished
            | Phase::Stopped
            | Phase::Interrupted) => phase,
        };
        let steps = self.count;
        let plan = self.checklist.as_ref().map(|checklist| {
            let mut plan = checklist.clone();
            match phase {
                Phase::Working | Phase::Retrying(_) => {}
                Phase::Finished => {
                    plan.answered();
                    plan.stop();
                }
                Phase::Stopped | Phase::Interrupted => plan.stop(),
            }
            plan
        });
        Card {
            helpers: self
                .helpers
                .as_ref()
                .and_then(|helpers| helpers.title(phase)),
            switched: self.switched.clone(),
            resumed: matches!(self.pickup, Pickup::Resumed)
                && matches!(phase, Phase::Working | Phase::Retrying(_) | Phase::Finished),
            heading: match phase {
                Phase::Working => Heading::Working {
                    words: self.working_title(),
                    step: steps,
                },
                Phase::Retrying(until) => Heading::Retrying {
                    until,
                    step: self.remark.as_ref().map(|_| self.working_title()),
                },
                Phase::Finished => Heading::Finished {
                    plan: plan.as_ref().map(Plan::title),
                    steps,
                },
                Phase::Stopped => Heading::Stopped {
                    step: steps,
                    reason: "Stopped",
                },
                Phase::Interrupted => Heading::Stopped {
                    step: steps,
                    reason: "Interrupted by restart",
                },
            },
            tasks: plan.map_or_else(|| vec![self.task(phase)], |plan| plan.tasks().collect()),
            failures: self.failure_text(phase),
        }
    }

    fn failure_text(&self, phase: Phase) -> String {
        if let Some(step) = &self.latest
            && step.state == State::Running
            && matches!(phase, Phase::Stopped | Phase::Interrupted | Phase::Finished)
        {
            let mut failures = self.failures.clone();
            failures.push(step.words.text(), self.count, "stopped");
            return failures.text();
        }
        self.failures.text()
    }

    fn task(&self, phase: Phase) -> (String, &'static str) {
        let (title, state) = match &self.latest {
            Some(step) => (step.row(), step.state),
            None => ("Model response".to_owned(), State::Running),
        };
        let shown = match (state, phase) {
            (State::Running, Phase::Finished) if self.latest.is_none() => State::Ticked,
            (State::Running, Phase::Finished | Phase::Stopped | Phase::Interrupted) => {
                State::CutShort
            }
            (State::Running, Phase::Working | Phase::Retrying(_))
            | (State::Ticked | State::CutShort, _) => state,
        };
        (title, shown.status())
    }

    fn working_title(&self) -> String {
        let mut words = Vec::new();
        if let Some(remark) = &self.remark {
            words.push(remark.clone());
        }
        if let Some(step) = &self.latest {
            words.push(step.words.text());
        }
        if matches!(self.inference, Inference::Waiting) {
            words.push("Waiting for model".to_owned());
        }
        if words.is_empty() {
            return "Working".to_owned();
        }
        words.join(" · ")
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Heading {
    Working {
        words: String,
        step: usize,
    },
    Retrying {
        until: Instant,
        step: Option<String>,
    },
    Finished {
        plan: Option<&'static str>,
        steps: usize,
    },
    Stopped {
        step: usize,
        reason: &'static str,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Card {
    helpers: Option<String>,
    switched: Option<String>,
    resumed: bool,
    heading: Heading,
    tasks: Vec<(String, &'static str)>,
    failures: String,
}

impl Card {
    pub(crate) fn title(&self, elapsed: Duration) -> String {
        let clock = clock(elapsed);
        let mut title = match &self.heading {
            Heading::Working { words, step: 0 } => format!("{words} · {clock}"),
            Heading::Working { words, step } => format!("{words} · step {step} · {clock}"),
            Heading::Retrying { until, step } => {
                let retry = retry_line(until.saturating_duration_since(Instant::now()));
                match step {
                    Some(words) => format!("{words} · {retry}"),
                    None => retry,
                }
            }
            Heading::Finished {
                plan: None,
                steps: 0,
            } => format!("Finished · {clock}"),
            Heading::Finished { plan, steps } => plan
                .map(str::to_owned)
                .into_iter()
                .chain(step_count(*steps))
                .chain([clock])
                .collect::<Vec<_>>()
                .join(" · "),
            Heading::Stopped { step: 0, reason } => format!("{reason} · {clock}"),
            Heading::Stopped { step, reason } => format!("{reason} at step {step} · {clock}"),
        };
        if self.resumed {
            title = format!("Resumed after restart · {title}");
        }
        if let Some(switch) = &self.switched {
            title.push_str(&format!(" · {switch}"));
        }
        if let Some(helpers) = &self.helpers {
            title.push_str(&format!(" · {helpers}"));
        }
        title
    }

    pub(super) fn blocks(&self, title: &str, block_id: &str) -> Vec<Value> {
        let mut blocks = vec![super::plan::block(title, block_id, &self.tasks)];
        if !self.failures.is_empty() {
            blocks.push(json!({
                "type": "section",
                "expand": true,
                "text": {"type": "plain_text", "text": self.failures},
            }));
        }
        blocks
    }
}

pub(super) fn clock(elapsed: Duration) -> String {
    let seconds = elapsed.as_secs();
    match (seconds / 3600, seconds / 60 % 60, seconds % 60) {
        (0, 0, seconds) => format!("{seconds}s"),
        (0, minutes, seconds) => format!("{minutes}m {seconds}s"),
        (hours, minutes, _) => format!("{hours}h {minutes}m"),
    }
}
