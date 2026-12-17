use dekopon_agent::ProgressNote;
use serde_json::{Value, json};

pub(crate) const INSTRUCTIONS: &str = "For longer work with several steps, you can show a live Slack checklist. Skip it for short tasks. Start the first step with `chat-progress 'plan: Read | Compare | Write'`, using your own titles (keep the whole note under 100 characters). As each step finishes, start the next with `chat-progress 'plan: 2'`, then `chat-progress 'plan: 3'`, and so on. Only after finishing the last step, send `chat-progress 'plan: done'`. Then give the full answer separately; never list it as a step.";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Plan {
    steps: Vec<String>,
    stage: Stage,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stage {
    Running(usize),
    DoneEarly(usize),
    Stopped(usize),
    Complete,
}

impl Plan {
    pub(crate) fn start(note: &ProgressNote) -> Option<Self> {
        let titles = note.as_str().strip_prefix("plan: ")?;
        let steps: Vec<_> = titles.split('|').map(|s| s.trim().to_owned()).collect();
        if steps.len() < 2 || steps.iter().any(String::is_empty) {
            return None;
        }
        Some(Self {
            steps,
            stage: Stage::Running(0),
        })
    }

    pub(crate) fn advance(&mut self, note: &ProgressNote) -> bool {
        let Some(next) = note.as_str().strip_prefix("plan: ") else {
            return false;
        };
        let (current, following) = match self.stage {
            Stage::Running(index) => (index, Stage::Running(index + 1)),
            Stage::DoneEarly(index) => (index, Stage::DoneEarly(index + 1)),
            Stage::Stopped(_) | Stage::Complete => return false,
        };
        let last = current + 1 == self.steps.len();
        if next == "done" {
            self.stage = if last {
                Stage::Complete
            } else {
                Stage::DoneEarly(current)
            };
            return last;
        }
        if last || next != (current + 2).to_string() {
            return false;
        }
        self.stage = following;
        true
    }

    pub(crate) fn answered(&mut self) {
        self.stage = match self.stage {
            Stage::DoneEarly(_) => Stage::Complete,
            stage @ (Stage::Running(_) | Stage::Stopped(_) | Stage::Complete) => stage,
        };
    }

    pub(crate) fn stop(&mut self) {
        self.stage = match self.stage {
            Stage::Running(index) | Stage::DoneEarly(index) => Stage::Stopped(index),
            stage @ (Stage::Stopped(_) | Stage::Complete) => stage,
        };
    }

    fn title(&self) -> &'static str {
        match self.stage {
            Stage::Running(_) | Stage::DoneEarly(_) => "Plan",
            Stage::Stopped(_) => "Plan stopped",
            Stage::Complete => "Plan complete",
        }
    }

    fn status(&self, index: usize) -> &'static str {
        match self.stage {
            Stage::Complete => "complete",
            Stage::Running(i) | Stage::DoneEarly(i) | Stage::Stopped(i) if index < i => "complete",
            Stage::Running(i) | Stage::DoneEarly(i) if index > i => "pending",
            Stage::Running(_) | Stage::DoneEarly(_) => "in_progress",
            // Slack draws a pending step as still running, even under a stopped title.
            Stage::Stopped(_) => "error",
        }
    }

    pub(crate) fn fallback(&self) -> String {
        let mut text = self.title().to_owned();
        for (index, step) in self.steps.iter().enumerate() {
            text.push_str(&format!(
                "\n{}: {step}",
                self.status(index).replace('_', " ")
            ));
        }
        text
    }

    pub(super) fn block(&self) -> Value {
        let tasks: Vec<_> = self
            .steps
            .iter()
            .enumerate()
            .map(|(index, step)| {
                json!({
                    "task_id": (index + 1).to_string(),
                    "title": step,
                    "status": self.status(index),
                })
            })
            .collect();
        json!({"type": "plan", "title": self.title(), "tasks": tasks})
    }
}
