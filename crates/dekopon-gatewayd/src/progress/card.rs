use super::{
    Chat, ProgressText,
    adapter::Notes,
    chat::{CallFailure, Pace, due},
};
use crate::transport::{
    MessageRef, ProgressMessage as _,
    slack::{
        PlanBlockId, SlackReplier, WorkingCard,
        card::{Phase, Steps},
        plan::Plan,
    },
};
use std::time::Duration;
use tokio::{sync::watch, time::Instant};

const CLOCK_EVERY: Duration = Duration::from_secs(15);
const LAST_POSTS: Duration = Duration::from_secs(90);

enum List {
    Hidden,
    Checklist(watch::Receiver<Option<Plan>>),
    Card(watch::Receiver<Steps>),
}

pub(super) struct Posted {
    list: List,
    block_id: Option<PlanBlockId>,
    message: Option<(MessageRef, ProgressText)>,
    working: Option<WorkingCard>,
    pace: Pace,
    retry: Option<Instant>,
    held: Option<Instant>,
    dirty: bool,
    pub(super) draws: u32,
}
impl Posted {
    pub fn new(notes: &Notes) -> Self {
        let (list, primitive) = match notes {
            Notes::Card(steps) => (List::Card(steps.subscribe()), "card"),
            Notes::Plan(plan) => (List::Checklist(plan.subscribe()), "progress"),
            Notes::Hidden | Notes::Line => (List::Hidden, "progress"),
        };
        Self {
            list,
            block_id: None,
            message: None,
            working: None,
            pace: Pace::new(primitive),
            retry: None,
            held: None,
            dirty: true,
            draws: 0,
        }
    }
    pub fn checklist(&self) -> bool {
        matches!(self.list, List::Checklist(_))
    }
    pub fn visible(&self) -> bool {
        self.message.is_some()
    }
    pub fn showing_card(&self) -> bool {
        self.working.is_some() && self.visible()
    }
    pub fn pending(&self) -> bool {
        if self.pace.given_up() || self.visible() {
            return false;
        }
        match &self.list {
            List::Card(steps) => steps.borrow().ready(),
            List::Checklist(plan) => plan.borrow().is_some() && (self.dirty || self.held.is_some()),
            List::Hidden => false,
        }
    }
    pub fn retrying(&mut self, until: Option<Instant>) {
        self.dirty |= self.retry != until && matches!(self.list, List::Card(_));
        self.retry = until;
    }
    pub fn next(&self, chat: &Chat) -> Option<Instant> {
        if self.pace.given_up() || chat.inputs.target.is_none() {
            return None;
        }
        if let Some(at) = self.held {
            return Some(at);
        }
        let every = match &self.list {
            List::Hidden => return None,
            List::Checklist(plan) => {
                if !self.dirty || plan.borrow().is_none() {
                    return None;
                }
                chat.inputs.driver.progress()?.limits().min_edit_interval
            }
            List::Card(steps) => {
                if !self.visible() {
                    return steps.borrow().ready().then(Instant::now);
                }
                let every = self
                    .working
                    .as_ref()
                    .map_or(Duration::ZERO, WorkingCard::pace);
                if self.dirty {
                    every
                } else {
                    CLOCK_EVERY.max(every)
                }
            }
        };
        Some(self.pace.next(every))
    }
    pub async fn changed(&mut self) {
        let changed = match &mut self.list {
            List::Hidden => std::future::pending().await,
            List::Checklist(plan) => plan.changed().await,
            List::Card(steps) => steps.changed().await,
        };
        match changed {
            Ok(()) => self.dirty = true,
            Err(_closed) => std::future::pending().await,
        }
    }
    fn text(
        &mut self,
        slack: &SlackReplier,
        phase: Phase,
        elapsed: Duration,
    ) -> Option<ProgressText> {
        let mut block_id = || {
            *self
                .block_id
                .get_or_insert_with(|| slack.next_plan_block_id())
        };
        match &self.list {
            List::Hidden => None,
            List::Checklist(plan) => {
                let mut plan = plan.borrow().clone()?;
                match phase {
                    Phase::Finished => {
                        plan.answered();
                        plan.stop();
                    }
                    Phase::Stopped | Phase::Interrupted => plan.stop(),
                    Phase::Working | Phase::Retrying(_) => {}
                }
                Some(ProgressText::Plan {
                    block_id: block_id(),
                    fallback: plan.fallback(),
                    plan,
                })
            }
            List::Card(steps) => {
                let steps = steps.borrow();
                if self.message.is_none() && !steps.ready() {
                    return None;
                }
                let card = steps.card(phase);
                Some(ProgressText::Card {
                    block_id: block_id(),
                    title: card.title(elapsed),
                    card,
                })
            }
        }
    }
    async fn write(&mut self, chat: &Chat, text: ProgressText, phase: Phase) {
        let i = &chat.inputs;
        let (Some(slack), Some(target)) = (i.driver.slack(), &i.target) else {
            return;
        };
        let creating = !self.visible();
        let card = matches!(self.list, List::Card(_));
        if card {
            self.working.get_or_insert_with(|| slack.working_card());
            self.draws += 1;
        }
        let call = async {
            if let Some((message, _)) = self.message.as_ref() {
                match phase {
                    Phase::Working | Phase::Retrying(_) => slack.edit(message, &text).await?,
                    Phase::Stopped | Phase::Interrupted | Phase::Finished => {
                        slack.settle(message, &text).await?
                    }
                }
                Ok(None)
            } else {
                match &text {
                    ProgressText::Card { .. } => slack.post_card(target, &i.reply, &text).await,
                    ProgressText::Plan { .. } => {
                        let thread = target
                            .slack_thread()
                            .ok_or(crate::transport::TransportError::Misaddressed)?;
                        slack.post_card(target, &thread, &text).await
                    }
                    ProgressText::Line(_) => slack.post(target, &text).await,
                }
                .map(Some)
            }
        };
        let result = chat.calls.show(self.pace.primitive, None, call).await;
        let method = if creating {
            "chat.postMessage"
        } else {
            "chat.update"
        };
        self.held = None;
        if let Err(failure) = &result
            && !failure.may_have_landed()
        {
            self.held = slack.paused_until(method);
        }
        if self.held.is_none() {
            self.pace.observe(&chat.calls, creating, &result)
        }
        if !card && !matches!(result, Err(CallFailure::Skipped)) {
            self.draws += 1
        }
        match result {
            Ok(Some(message)) => self.message = Some((message, text)),
            Ok(None) => {
                if let Some((_, shown)) = &mut self.message {
                    *shown = text;
                }
            }
            Err(_reported) if card && self.held.is_none() => {
                self.held = Some(Instant::now() + CLOCK_EVERY)
            }
            Err(_reported) => {}
        }
    }
    pub async fn show(&mut self, chat: &Chat, elapsed: Duration) {
        let Some(slack) = chat.inputs.driver.slack() else {
            return;
        };
        self.dirty = false;
        self.held = None;
        let phase = self.retry.map_or(Phase::Working, Phase::Retrying);
        if let Some(text) = self.text(slack, phase, elapsed) {
            if self
                .message
                .as_ref()
                .is_some_and(|(_, shown)| shown == &text)
            {
                self.pace.written_now();
            } else {
                self.write(chat, text, phase).await;
            }
        }
        self.dirty = self.pending();
    }
    pub async fn finish(&mut self, chat: &Chat, ending: Option<Phase>, elapsed: Duration) {
        let Some(slack) = chat.inputs.driver.slack() else {
            return;
        };
        if chat.inputs.target.is_none() {
            return;
        }
        match &self.list {
            List::Hidden => return,
            List::Checklist(_)
                if !self.visible()
                    && self.held.is_some()
                    && matches!(ending, Some(Phase::Finished)) => {}
            List::Checklist(_) => {
                let Some(text) = self.text(slack, ending.unwrap_or(Phase::Stopped), elapsed) else {
                    return;
                };
                let Some((message, _)) = &self.message else {
                    return;
                };
                if matches!(&text, ProgressText::Plan { plan, .. } if plan.is_complete()) {
                    drop(
                        chat.calls
                            .show("plan-finish", None, slack.settle(message, &text))
                            .await,
                    );
                } else if chat
                    .calls
                    .show("plan-finish", None, slack.edit(message, &text))
                    .await
                    .is_err()
                {
                    drop(chat.calls.show("delete", None, slack.delete(message)).await);
                }
                return;
            }
            List::Card(_) => {}
        };
        let Some(phase) = ending else {
            if let Some((message, _)) = &self.message {
                let result = super::chat::bounded(slack.delete(message)).await;
                let category = result.as_ref().err().map(CallFailure::category);
                super::trace::rendered(None, "card", None, "removed", category);
            }
            return;
        };
        let until = Instant::now() + LAST_POSTS;
        loop {
            let Some(text) = self.text(slack, phase, elapsed) else {
                return;
            };
            if self.visible() {
                self.write(chat, text, phase).await;
                return;
            }
            if self.pace.given_up() || Instant::now() > until {
                return;
            }
            if let Some(at) = slack.paused_until("chat.postMessage") {
                if at > until {
                    super::trace::rendered(
                        None,
                        self.pace.primitive,
                        None,
                        "ok",
                        Some("held-too-long"),
                    );
                    return;
                }
                due(Some(at)).await;
            }
            self.write(chat, text, phase).await;
            if self.visible()
                || (!self.pace.failed() && slack.paused_until("chat.postMessage").is_none())
            {
                return;
            }
        }
    }
}
