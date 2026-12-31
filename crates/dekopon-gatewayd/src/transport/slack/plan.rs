use std::time::Duration;

use dekopon_agent::{ProgressEvent, ProgressNote};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::card::clock;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Item {
    title: String,
    took: Option<Duration>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Plan {
    steps: Vec<Item>,
    started: Instant,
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
        let titles = note.checklist()?;
        let steps: Vec<_> = titles
            .split('|')
            .map(|s| Item {
                title: s.trim().to_owned(),
                took: None,
            })
            .collect();
        if steps.len() < 2 || steps.iter().any(|item| item.title.is_empty()) {
            return None;
        }
        Some(Self {
            steps,
            started: Instant::now(),
            stage: Stage::Running(0),
        })
    }

    // Says whether the person would see a difference.
    pub(crate) fn observe(shown: &mut Option<Self>, event: &ProgressEvent) -> bool {
        if let ProgressEvent::Note { text, .. } = event {
            return Self::note(shown, text);
        }
        // A failure can still reach the person as an answer, which must not complete the plan.
        if let Some(plan) = shown {
            plan.observe_end(event);
        }
        false
    }

    pub(super) fn observe_end(&mut self, event: &ProgressEvent) {
        if let ProgressEvent::Failed { .. } | ProgressEvent::Cancelled { .. } = event {
            self.stop();
        } else if let ProgressEvent::Finished { .. } = event {
            self.end_item();
        }
    }

    fn note(shown: &mut Option<Self>, note: &ProgressNote) -> bool {
        if let Some(plan) = shown {
            return plan.advance(note);
        }
        *shown = Self::start(note);
        shown.is_some()
    }

    pub(crate) fn unmoved(shown: Option<&Self>, note: &ProgressNote) -> Option<String> {
        note.checklist()?;
        let mut after = shown.cloned();
        Self::note(&mut after, note);
        if after.as_ref() != shown {
            return None;
        }
        let Some(plan) = shown else {
            return Some(
                "no checklist is showing; start one with 2 or more steps: `chat-progress 'plan: Read | Compare'`"
                    .to_owned(),
            );
        };
        let index = match plan.stage {
            Stage::Running(index) | Stage::DoneEarly(index) => index,
            Stage::Stopped(_) => {
                return Some("the checklist has stopped; nothing more moves it".to_owned());
            }
            Stage::Complete => {
                return Some("the checklist is complete; nothing more moves it".to_owned());
            }
        };
        let (step, steps) = (index + 1, plan.steps.len());
        let next = if step == steps {
            "done".to_owned()
        } else {
            (step + 1).to_string()
        };
        Some(format!(
            "the checklist still shows step {step} of {steps}, \"{}\"; send `plan: {next}` when it's done",
            plan.steps[index].title
        ))
    }

    pub(crate) fn advance(&mut self, note: &ProgressNote) -> bool {
        let Some(next) = note.checklist() else {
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
                self.end_item();
                Stage::Complete
            } else {
                Stage::DoneEarly(current)
            };
            return last;
        }
        if last || next != (current + 2).to_string() {
            return false;
        }
        self.end_item();
        self.stage = following;
        true
    }

    pub(crate) fn end_item(&mut self) {
        let index = match self.stage {
            Stage::Running(index) | Stage::DoneEarly(index) => index,
            Stage::Stopped(_) | Stage::Complete => return,
        };
        let took = &mut self.steps[index].took;
        if took.is_none() {
            let now = Instant::now();
            *took = Some(now.duration_since(self.started));
            self.started = now;
        }
    }

    pub(crate) fn answered(&mut self) {
        self.end_item();
        self.stage = match self.stage {
            Stage::DoneEarly(_) => Stage::Complete,
            stage @ (Stage::Running(_) | Stage::Stopped(_) | Stage::Complete) => stage,
        };
    }

    pub(crate) fn stop(&mut self) {
        self.end_item();
        self.stage = match self.stage {
            Stage::Running(index) | Stage::DoneEarly(index) => Stage::Stopped(index),
            stage @ (Stage::Stopped(_) | Stage::Complete) => stage,
        };
    }

    pub(super) fn current(&self) -> usize {
        match self.stage {
            Stage::Running(index) | Stage::DoneEarly(index) | Stage::Stopped(index) => index,
            Stage::Complete => self.steps.len() - 1,
        }
    }

    pub(crate) fn is_complete(&self) -> bool {
        match self.stage {
            Stage::Complete => true,
            Stage::Running(_) | Stage::DoneEarly(_) | Stage::Stopped(_) => false,
        }
    }

    pub(super) fn tasks(&self) -> impl Iterator<Item = (String, &'static str)> {
        self.steps.iter().enumerate().map(|(index, step)| {
            let title = match step.took {
                Some(took) => format!("{} · {}", step.title, clock(took)),
                None => step.title.clone(),
            };
            (title, self.status(index))
        })
    }

    pub(super) fn title(&self) -> &'static str {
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
        for (step, status) in self.tasks() {
            text.push_str(&format!("\n{}: {step}", status.replace('_', " ")));
        }
        text
    }

    pub(super) fn block(&self, block_id: &str) -> Value {
        let tasks: Vec<_> = self
            .tasks()
            .enumerate()
            .map(|(index, (step, status))| {
                json!({
                    "task_id": (index + 1).to_string(),
                    "title": step,
                    "status": status,
                })
            })
            .collect();
        json!({"type": "plan", "block_id": block_id, "title": self.title(), "tasks": tasks})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        progress::note_event,
        transport::slack::card::{Phase, Steps},
    };
    use dekopon_agent::{CancelSource, FailureClass, SessionOutcome};

    #[tokio::test]
    async fn early_done_allows_an_advance_and_the_last_done_freezes_a_long_title() {
        let title = "é".repeat(90);
        let start = note_event(&format!("plan: A | {title}"), None).await;
        let second = note_event("plan: 2", None).await;
        let done = note_event("plan: done", None).await;
        tokio::time::pause();
        let mut plan = None;
        let mut steps = Steps::default();
        for (seconds, event, changed) in [
            (0, &start, true),
            (2, &done, false),
            (5, &second, true),
            (65, &done, true),
            (60, &done, false),
        ] {
            tokio::time::advance(Duration::from_secs(seconds)).await;
            assert_eq!(Plan::observe(&mut plan, event), changed);
            assert_eq!(steps.observe(event, 0, false), changed);
        }
        let plan = plan.unwrap();
        let tasks = json!([
            {"task_id":"1", "title":"A · 7s", "status":"complete"},
            {"task_id":"2", "title":format!("{title} · 1m 5s"), "status":"complete"},
        ]);
        assert_eq!(plan.block("id")["tasks"], tasks);
        assert_eq!(
            steps.card(0, Phase::Finished).block("title", "id")["tasks"],
            tasks
        );
        assert_eq!(
            plan.fallback(),
            format!("Plan complete\ncomplete: A · 7s\ncomplete: {title} · 1m 5s")
        );
    }

    #[tokio::test]
    async fn only_started_items_keep_their_time_across_advances_and_terminal_redraws() {
        let start = note_event("plan: Read | Compare | Write", None).await;
        let second = note_event("plan: 2", None).await;
        let third = note_event("plan: 3", None).await;
        let done = note_event("plan: done", None).await;
        let finished = ProgressEvent::Finished {
            models: vec![],
            outcome: SessionOutcome::Answered,
            steps: 1,
            tool_calls: 0,
            elapsed: Duration::from_secs(90),
        };
        let failed = ProgressEvent::Failed {
            class: FailureClass::StepBudget,
        };
        let cancelled = ProgressEvent::Cancelled {
            by: CancelSource::Restart,
        };
        tokio::time::pause();
        for (ending, phase, heading, status) in [
            (&cancelled, Phase::Stopped, "Plan stopped", "error"),
            (&failed, Phase::Finished, "Plan stopped", "error"),
            (&finished, Phase::Finished, "Plan complete", "complete"),
        ] {
            let mut steps = Steps::default();
            let mut plan = None;
            let mut emit = |event: &ProgressEvent| {
                let changed = Plan::observe(&mut plan, event);
                assert_eq!(steps.observe(event, 0, false), changed);
                changed
            };
            assert!(emit(&start));
            tokio::time::advance(Duration::from_secs(2)).await;
            assert!(!emit(&third));
            assert!(!emit(&ProgressEvent::Steered { step: 1 }));
            assert!(!emit(&ProgressEvent::Retrying {
                deadline: Instant::now() + Duration::from_secs(30)
            }));
            tokio::time::advance(Duration::from_secs(5)).await;
            assert!(!emit(&ProgressEvent::RetryAnswered));
            assert!(emit(&second));
            tokio::time::advance(Duration::from_secs(4)).await;
            assert!(!emit(&second));
            if let Phase::Finished = phase {
                assert!(!emit(&done));
            }
            tokio::time::advance(Duration::from_secs(9)).await;
            assert!(!emit(ending));
            tokio::time::advance(Duration::from_secs(60)).await;
            let mut shown = plan.unwrap();
            shown.answered();
            let tasks = json!([
                {"task_id":"1", "title":"Read · 7s", "status":"complete"},
                {"task_id":"2", "title":"Compare · 13s", "status":status},
                {"task_id":"3", "title":"Write", "status":status},
            ]);
            for _ in 0..2 {
                assert_eq!(shown.block("id")["tasks"], tasks);
                assert_eq!(
                    shown.fallback(),
                    format!(
                        "{heading}\ncomplete: Read · 7s\n{status}: Compare · 13s\n{status}: Write"
                    )
                );
                assert_eq!(steps.card(0, phase).block("title", "id")["tasks"], tasks);
                tokio::time::advance(Duration::from_secs(60)).await;
            }
        }
    }
}
