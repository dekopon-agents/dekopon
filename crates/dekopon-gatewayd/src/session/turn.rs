use super::*;
use crate::{
    config::{MemoryKnobs, ResolvedLiveness},
    store::CheckState,
};

mod brief;
mod end;
mod equip;
mod recall;
mod run;
mod show;
mod who;

use brief::{AtEnd, Given, Joins, Prompt, Sent, Told, brief};
use end::end;
use equip::{Equipped, equip};
use recall::{Held, ModelChoice, Recalled, Replay, recall};
use run::Run;
use show::{Showing, Shows, show};
use who::{Who, admit, report_failure};

const SESSION_TARGET: &str = "dekopon_gatewayd::session";

pub(super) type Over = Box<Ended>;

pub(super) struct TurnStart<'a> {
    pub(super) offered: Offered<'a>,
    pub(super) look: Look,
    pub(super) reach: Reach,
    pub(super) arriving: Vec<crate::asset::PendingAsset>,
    pub(super) cancellation: SessionCancellation,
    pub(super) turn: Arc<TurnFile>,
}

pub(super) struct Offered<'a> {
    pub(super) receipts: &'a mut Dispositions,
    pub(super) cut_wake: Option<&'a crate::wake::store::CutWake>,
}

pub(super) struct Look {
    pub(super) timing: crate::progress::TurnTiming,
    pub(super) sign: Option<WaitingSign>,
}

pub(super) struct Reach {
    calls: Option<TurnCalls>,
    routes: Arc<RoutingTable>,
    questions: Arc<TurnQuestions>,
}

impl Reach {
    pub(super) fn new(serving: &Serving, questions: &Arc<TurnQuestions>) -> Self {
        Self {
            calls: serving.calls.clone(),
            routes: Arc::clone(&serving.routes),
            questions: Arc::clone(questions),
        }
    }
}

#[derive(Clone, Copy)]
struct At<'a> {
    runner: &'a SessionRunner,
    route: &'a BoundRoute,
    message: &'a InboundMessage,
    driver: &'a Arc<dyn ChatDriver>,
    cancellation: &'a SessionCancellation,
    turn: &'a Arc<TurnFile>,
}

impl<'a> At<'a> {
    fn is_follow(self) -> bool {
        self.message.message_id.is_followed_line()
    }

    fn room_follow(self) -> bool {
        self.is_follow() && self.message.is_slack_group_dm()
    }

    fn subagent_asked(self) -> bool {
        matches!(self.message.message_id, MessageId::Subagent { .. })
    }

    fn repeating_check(self) -> bool {
        match self.message.message_id.wake_origin() {
            Some(crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready))) => true,
            Some(
                crate::wake::WakeOrigin::Reminder(_)
                | crate::wake::WakeOrigin::Scheduled
                | crate::wake::WakeOrigin::Repeat(None | Some(crate::store::CheckState::Failed))
                | crate::wake::WakeOrigin::Subscription(_)
                | crate::wake::WakeOrigin::Digest(_),
            )
            | None => false,
        }
    }

    fn digest(self) -> Option<CheckState> {
        match self.message.message_id.wake_origin() {
            Some(crate::wake::WakeOrigin::Digest(state)) => Some(*state),
            Some(
                crate::wake::WakeOrigin::Reminder(_)
                | crate::wake::WakeOrigin::Scheduled
                | crate::wake::WakeOrigin::Repeat(_)
                | crate::wake::WakeOrigin::Subscription(_),
            )
            | None => None,
        }
    }

    fn reminder(self) -> Option<&'a str> {
        self.message.message_id.reminder()
    }

    fn liveness(self) -> Arc<ResolvedLiveness> {
        self.route
            .indicators
            .get(&self.message.conversation.kind)
            .cloned()
            .unwrap_or_default()
    }

    fn card_route(self) -> bool {
        self.liveness().settings.progress == crate::config::ProgressSurface::Card
    }

    fn thread(self) -> (ThreadRoot, Option<&'a str>) {
        let thread = self
            .message
            .conversation
            .thread
            .as_deref()
            .zip(self.message.message_id.native_id());
        match thread {
            Some((root, id)) if root == id => (ThreadRoot::Included, None),
            Some((root, _)) => (ThreadRoot::Absent, Some(root)),
            None => (ThreadRoot::Absent, None),
        }
    }

    fn capture_cap(self) -> Option<usize> {
        self.route
            .memory_knobs
            .as_ref()
            .filter(|_| self.runner.journal.is_some())
            .map(|knobs| knobs.capture_max_item_bytes as usize)
    }
}

struct Clock {
    now: dekopon_model_token_governor::UnixMillis,
    reference: String,
}

impl Clock {
    fn read(runner: &SessionRunner) -> Result<Self, Over> {
        let now = runner.metering.now();
        let time_reference = match task_time_reference(now) {
            Ok(reference) => reference,
            Err(error) => {
                dekopon_core::error_event!(
                    target: SESSION_TARGET,
                    event: "gateway_turn_failed",
                    class: "time-reference",
                    error: &error
                );
                return Err(Box::new(Ended::failed("time-reference")));
            }
        };
        Ok(Self {
            now,
            reference: time_reference,
        })
    }
}

fn open_with_jobs(at: At<'_>, who: &Who, offered: &Offered<'_>) {
    if who.reporting_jobs {
        let files = job_reports(offered.receipts, offered.cut_wake)
            .flat_map(|ticket| ticket.files().iter().cloned())
            .collect();
        at.turn.endings.lock().opening = match at.message.message_id {
            MessageId::Job { .. } => OpeningJobs::Alone(files),
            MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Github(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Wake { .. }
            | MessageId::Subagent { .. }
            | MessageId::Resumed(_) => OpeningJobs::Paired(files),
        };
    }
}

pub(super) async fn session_turn(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &mut InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    start: TurnStart<'_>,
    publication: &mut Option<asset::Publication>,
) -> Result<Ended, Over> {
    let TurnStart {
        mut offered,
        look,
        reach,
        arriving,
        cancellation,
        turn,
    } = start;
    let clock = Clock::read(runner)?;

    let (who, leg, moves) = admit(runner, route, message, driver, &cancellation, &offered).await?;
    let at = At {
        runner,
        route,
        message,
        driver,
        cancellation: &cancellation,
        turn: &turn,
    };

    let recalled = recall(at, &who, &leg, moves, arriving, publication).await?;
    let (given, mut at_end) = brief(at, &who, &leg, recalled, clock, &mut offered).await;
    open_with_jobs(at, &who, &offered);

    let shows = show(at, &who, leg, &given.assets, look).await;

    let (run, equipped) = equip(at, &who, given, shows, reach, &mut at_end).await?;

    let ran = runner
        .thread_owner
        .run(
            &runner.shell_threads,
            crate::threads::Work::Turn,
            move || run.go(),
        )
        .await;

    Ok(end(at, &who, at_end, equipped, ran, offered.receipts).await)
}
