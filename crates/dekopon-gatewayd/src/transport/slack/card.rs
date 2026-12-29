use std::time::Duration;

use dekopon_agent::{CommandWord, ProgressEvent, ProgressNote, StepCommand, StepOutcome};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::plan::Plan;
use crate::progress::{ProgressDetail, retry_line};

const STEPS_PER_CARD: usize = 50;
const MAX_WORDS_CHARS: usize = 80;
// Slack gives no ceiling for a message's task details; its streams drop details over 12,000.
const MAX_LISTED_CHARS: usize = 11_000;

#[derive(Clone, Debug)]
enum Words {
    Said(String),
    Written(StepCommand),
    Command(CommandWord),
    Script,
}

impl Words {
    fn said(note: &ProgressNote) -> Self {
        let words = note.as_str();
        if words.chars().count() <= MAX_WORDS_CHARS {
            return Self::Said(words.to_owned());
        }
        let kept: String = words.chars().take(MAX_WORDS_CHARS - 1).collect();
        Self::Said(format!("{}…", kept.trim_end()))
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

    fn mark(self) -> char {
        match self {
            Self::Running => '◌',
            Self::Ticked => '✓',
            Self::CutShort => '✗',
        }
    }
}

#[derive(Clone, Debug)]
struct Step {
    words: Words,
    state: State,
    item: usize,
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

#[derive(Clone, Debug)]
struct Checklist {
    plan: Plan,
    card: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum CardStart {
    #[default]
    Step,
    Note,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Steps {
    start: CardStart,
    detail: ProgressDetail,
    taken: Vec<Step>,
    checklist: Option<Checklist>,
    failed: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Phase {
    Working,
    Retrying(Instant),
    Finished,
    Stopped,
}

impl Steps {
    pub(crate) fn new(detail: ProgressDetail, start: CardStart) -> Self {
        Self {
            start,
            detail,
            ..Self::default()
        }
    }

    // Says whether the person would see a difference.
    pub(crate) fn observe(&mut self, event: &ProgressEvent) -> bool {
        match event {
            ProgressEvent::StepStarted { doing, command } => {
                let words = match self.detail {
                    ProgressDetail::Detailed => {
                        command.clone().map_or(Words::Script, Words::Written)
                    }
                    ProgressDetail::Plain => doing.as_ref().map_or(Words::Script, Words::said),
                    ProgressDetail::Off => Words::Script,
                };
                self.taken.push(Step {
                    words,
                    started: Instant::now(),
                    took: None,
                    state: State::Running,
                    item: self
                        .checklist
                        .as_ref()
                        .map_or(0, |checklist| checklist.plan.current()),
                });
                true
            }
            ProgressEvent::StepFinished { outcome } => self.running().is_some_and(|step| {
                step.took = Some(step.started.elapsed());
                step.state = match outcome {
                    StepOutcome::Finished => State::Ticked,
                    StepOutcome::Stopped | StepOutcome::TimedOut | StepOutcome::Refused => {
                        State::CutShort
                    }
                };
                true
            }),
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
                    checklist.plan.observe_end(event);
                }
                self.failed |= matches!(event, ProgressEvent::Failed { .. });
                false
            }
            ProgressEvent::Started { .. }
            | ProgressEvent::ModelTurn { .. }
            | ProgressEvent::Retrying { .. }
            | ProgressEvent::RetryAnswered
            | ProgressEvent::Steered { .. }
            | ProgressEvent::TextDelta { .. }
            | ProgressEvent::Answered { .. }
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
        let Some(checklist) = &mut self.checklist else {
            self.checklist = Plan::start(note).map(|plan| Checklist {
                plan,
                card: self.taken.len().div_ceil(STEPS_PER_CARD).saturating_sub(1),
            });
            return self.checklist.is_some();
        };
        let advanced = checklist.plan.advance(note);
        let item = checklist.plan.current();
        if let Some(step) = self.running() {
            step.item = item;
        }
        advanced
    }

    pub(crate) fn end_item(&mut self) {
        if let Some(checklist) = &mut self.checklist {
            checklist.plan.end_item();
        }
    }

    pub(crate) fn unmoved(&self, note: &ProgressNote) -> Option<String> {
        Plan::unmoved(self.checklist.as_ref().map(|shown| &shown.plan), note)
    }

    fn running(&mut self) -> Option<&mut Step> {
        self.taken
            .last_mut()
            .filter(|step| step.state == State::Running)
    }

    pub(crate) fn cards(&self) -> usize {
        if self.start == CardStart::Note {
            return 0;
        }
        self.checklist.as_ref().map_or_else(
            || self.taken.len().div_ceil(STEPS_PER_CARD),
            |checklist| checklist.card + 1,
        )
    }

    pub(crate) fn card(&self, index: usize, phase: Phase) -> Card {
        let first = index * STEPS_PER_CARD;
        if index + 1 < self.cards() {
            let last = first + STEPS_PER_CARD;
            return Card {
                heading: Heading::Span {
                    first: first + 1,
                    last,
                },
                tasks: tasks(&self.taken[first..last], Phase::Finished),
            };
        }
        let phase = match phase {
            Phase::Finished if self.failed => Phase::Stopped,
            phase @ (Phase::Working | Phase::Retrying(_) | Phase::Finished | Phase::Stopped) => {
                phase
            }
        };
        let steps = self.taken.len();
        let on_card = &self.taken[first..];
        let plan = self.checklist.as_ref().map(|checklist| {
            let mut plan = checklist.plan.clone();
            match phase {
                Phase::Working | Phase::Retrying(_) => {}
                Phase::Finished => {
                    plan.answered();
                    plan.stop();
                }
                Phase::Stopped => plan.stop(),
            }
            plan
        });
        Card {
            heading: match phase {
                Phase::Working => Heading::Working {
                    words: self
                        .taken
                        .last()
                        .map_or_else(|| "Working".to_owned(), |step| step.words.text()),
                    step: steps,
                },
                Phase::Retrying(until) => Heading::Retrying { until },
                Phase::Finished => Heading::Finished {
                    plan: plan.as_ref().map(Plan::title),
                    steps,
                },
                Phase::Stopped => Heading::Stopped { step: steps },
            },
            tasks: plan.map_or_else(
                || tasks(on_card, phase),
                |plan| {
                    plan.tasks()
                        .enumerate()
                        .map(|(item, (title, status))| Task {
                            title,
                            status,
                            listed: listed(on_card, item, phase),
                        })
                        .collect()
                },
            ),
        }
    }
}

// Slack draws a running step forever, so a card that has ended shows none.
fn shown(state: State, phase: Phase) -> State {
    match (state, phase) {
        (State::Running, Phase::Finished | Phase::Stopped) => State::CutShort,
        (State::Running, Phase::Working | Phase::Retrying(_))
        | (State::Ticked | State::CutShort, _) => state,
    }
}

fn tasks(steps: &[Step], phase: Phase) -> Vec<Task> {
    steps
        .iter()
        .map(|step| Task {
            title: step.row(),
            status: shown(step.state, phase).status(),
            listed: None,
        })
        .collect()
}

fn listed(steps: &[Step], item: usize, phase: Phase) -> Option<String> {
    let mut lines: Vec<_> = steps
        .iter()
        .filter(|step| step.item == item)
        .map(|step| format!("{} {}", shown(step.state, phase).mark(), step.row()))
        .collect();
    let mut chars = 0;
    let kept = lines
        .iter()
        .rev()
        .take_while(|line| {
            chars += line.chars().count() + 1;
            chars <= MAX_LISTED_CHARS
        })
        .count();
    let left_out = lines.len() - kept;
    lines.drain(..left_out);
    if left_out > 0 {
        lines.insert(0, format!("{left_out} earlier steps not shown"));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Task {
    title: String,
    status: &'static str,
    listed: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Heading {
    Span {
        first: usize,
        last: usize,
    },
    Working {
        words: String,
        step: usize,
    },
    Retrying {
        until: Instant,
    },
    Finished {
        plan: Option<&'static str>,
        steps: usize,
    },
    Stopped {
        step: usize,
    },
}

// Two cards are equal when only the clock in their titles would differ.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Card {
    heading: Heading,
    tasks: Vec<Task>,
}

impl Card {
    pub(crate) fn title(&self, elapsed: Duration) -> String {
        let clock = clock(elapsed);
        match &self.heading {
            Heading::Span { first, last } => format!("Steps {first} to {last}"),
            Heading::Working { words, step: 0 } => format!("{words} · {clock}"),
            Heading::Working { words, step } => format!("{words} · step {step} · {clock}"),
            Heading::Retrying { until } => {
                retry_line(until.saturating_duration_since(Instant::now()))
            }
            Heading::Finished { plan, steps } => {
                let count = match steps {
                    0 => None,
                    1 => Some("1 step".to_owned()),
                    steps => Some(format!("{steps} steps")),
                };
                plan.map(str::to_owned)
                    .into_iter()
                    .chain(count)
                    .chain([clock])
                    .collect::<Vec<_>>()
                    .join(" · ")
            }
            Heading::Stopped { step: 0 } => format!("Stopped · {clock}"),
            Heading::Stopped { step } => format!("Stopped at step {step} · {clock}"),
        }
    }

    pub(super) fn block(&self, title: &str, block_id: &str) -> Value {
        let tasks: Vec<_> = self
            .tasks
            .iter()
            .enumerate()
            .map(|(index, task)| {
                let mut drawn = json!({
                    "task_id": (index + 1).to_string(),
                    "title": task.title,
                    "status": task.status,
                });
                if let Some(listed) = &task.listed {
                    drawn["details"] = json!({
                        "type": "rich_text",
                        "elements": [{
                            "type": "rich_text_section",
                            "elements": [{"type": "text", "text": listed}],
                        }],
                    });
                }
                drawn
            })
            .collect();
        json!({"type": "plan", "block_id": block_id, "title": title, "tasks": tasks})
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
