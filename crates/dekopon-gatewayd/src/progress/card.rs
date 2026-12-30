use super::{
    Chat, ProgressText,
    adapter::Notes,
    chat::{CallFailure, Pace, due},
};
use crate::transport::{
    MessageRef, ProgressMessage as _,
    slack::{
        SlackReplier, WorkingCard,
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
    Cards(watch::Receiver<Steps>),
}

pub(super) struct Posted {
    list: List,
    messages: Vec<(MessageRef, ProgressText)>,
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
            Notes::Card(steps) => (List::Cards(steps.subscribe()), "card"),
            Notes::Plan(plan) => (List::Checklist(plan.subscribe()), "progress"),
            Notes::Hidden | Notes::Line => (List::Hidden, "progress"),
        };
        Self {
            list,
            messages: Vec::new(),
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
        !self.messages.is_empty()
    }
    pub fn showing_card(&self) -> bool {
        self.working.is_some() && self.visible()
    }
    pub fn pending(&self) -> bool {
        if self.pace.given_up() {
            return false;
        }
        match &self.list {
            List::Cards(steps) => steps.borrow().cards() > self.messages.len(),
            List::Checklist(plan) => {
                self.messages.is_empty()
                    && plan.borrow().is_some()
                    && (self.dirty || self.held.is_some())
            }
            List::Hidden => false,
        }
    }
    pub fn retrying(&mut self, until: Option<Instant>) {
        self.dirty |= self.retry != until && matches!(self.list, List::Cards(_));
        self.retry = until;
    }
    fn next(&self, chat: &Chat) -> Option<Instant> {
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
            List::Cards(steps) => {
                let steps = steps.borrow();
                if steps.cards() == 0 && self.messages.is_empty() {
                    return None;
                }
                let every = self
                    .working
                    .as_ref()
                    .map_or(Duration::ZERO, WorkingCard::pace);
                if self.messages.is_empty() {
                    return Some(Instant::now());
                }
                if self.dirty {
                    every
                } else {
                    CLOCK_EVERY.max(every)
                }
            }
        };
        Some(self.pace.next(every))
    }
    pub async fn ready(&mut self, chat: &Chat) {
        loop {
            let next = self.next(chat);
            tokio::select! {
                biased;
                () = due(next) => return,
                changed = async {
                    match &mut self.list {
                        List::Hidden => std::future::pending().await,
                        List::Checklist(plan) => plan.changed().await,
                        List::Cards(steps) => steps.changed().await,
                    }
                } => match changed {
                    Ok(()) => self.dirty = true,
                    Err(_closed) => return std::future::pending().await,
                },
            }
        }
    }
    fn text(
        &self,
        slack: &SlackReplier,
        index: usize,
        phase: Phase,
        elapsed: Duration,
    ) -> Option<ProgressText> {
        let block_id = || match self.messages.get(index).map(|(_, shown)| shown) {
            Some(ProgressText::Plan { block_id, .. } | ProgressText::Card { block_id, .. }) => {
                *block_id
            }
            Some(ProgressText::Line(_)) | None => slack.next_plan_block_id(),
        };
        match &self.list {
            List::Hidden => None,
            List::Checklist(plan) if index == 0 => {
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
            List::Checklist(_) => None,
            List::Cards(steps) => {
                let steps = steps.borrow();
                if index >= steps.cards().max(self.messages.len()) {
                    return None;
                }
                let card = steps.card(index, phase);
                Some(ProgressText::Card {
                    block_id: block_id(),
                    title: card.title(elapsed),
                    card,
                })
            }
        }
    }
    async fn write(&mut self, chat: &Chat, index: usize, text: ProgressText, phase: Phase) {
        let i = &chat.inputs;
        let (Some(slack), Some(target)) = (i.driver.slack(), &i.target) else {
            return;
        };
        let creating = index == self.messages.len();
        let card = matches!(self.list, List::Cards(_));
        if card {
            self.working.get_or_insert_with(|| slack.working_card());
            self.draws += 1;
        }
        let call = async {
            if let Some((message, _)) = self.messages.get(index) {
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
            Ok(Some(message)) => self.messages.push((message, text)),
            Ok(None) => {
                if let Some((_, shown)) = self.messages.get_mut(index) {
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
        let last = self.messages.len().saturating_sub(1);
        for index in last..=self.messages.len() {
            let Some(text) = self.text(slack, index, phase, elapsed) else {
                break;
            };
            if self
                .messages
                .get(index)
                .is_some_and(|(_, shown)| shown == &text)
            {
                self.pace.written_now();
                continue;
            }
            self.write(chat, index, text, phase).await;
            if self.held.is_some() || self.pace.given_up() {
                break;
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
        let count = match &self.list {
            List::Hidden => return,
            List::Checklist(_)
                if !self.visible()
                    && self.held.is_some()
                    && matches!(ending, Some(Phase::Finished)) =>
            {
                1
            }
            List::Checklist(_) => {
                let Some((message, _)) = self.messages.first() else {
                    return;
                };
                let Some(text) = self.text(slack, 0, ending.unwrap_or(Phase::Stopped), elapsed)
                else {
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
            List::Cards(steps) => steps.borrow().cards().max(self.messages.len()),
        };
        let Some(phase) = ending else {
            for (message, _) in &self.messages {
                let result = super::chat::bounded(slack.delete(message)).await;
                let category = result.as_ref().err().map(CallFailure::category);
                super::trace::rendered(None, "card", None, "removed", category);
            }
            return;
        };
        let until = Instant::now() + LAST_POSTS;
        for index in self.messages.len().saturating_sub(1)..count {
            loop {
                let Some(text) = self.text(slack, index, phase, elapsed) else {
                    return;
                };
                if let Some((_, shown)) = self.messages.get(index) {
                    if index + 1 == count || *shown != text {
                        self.write(chat, index, text, phase).await
                    }
                    break;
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
                self.write(chat, index, text, phase).await;
                if self.messages.len() > index {
                    break;
                }
                if !self.pace.failed() && slack.paused_until("chat.postMessage").is_none() {
                    return;
                }
            }
        }
    }
}
