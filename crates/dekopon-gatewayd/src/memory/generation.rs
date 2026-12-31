use std::{num::NonZeroU8, sync::Arc, time::SystemTime};

use dekopon_agent::memory::CapturedTurn;
use dekopon_concurrency::offload;
use tracing::Instrument as _;

use super::{
    engine::{Sender, SlotTask},
    journal::{self, CorruptStem},
    record::{
        ChoiceLine, GrantDigest, PinLine, RecordId, RetirementTold, RoomMessage, SummaryPlan,
        TurnId,
    },
};
use crate::{
    asset::AssetAccess, config::memory::SummaryModel, conversation::ConversationKey,
    follow::PendingFollow, routes::BoundRoute, session::SessionRunner,
};

pub(crate) struct PostReply {
    pub key: ConversationKey,
    pub granted: Vec<String>,
    pub access: AssetAccess,
    pub publication: Option<crate::asset::Publication>,
    pub captured: CapturedTurn,
    pub next_notice: Option<dekopon_agent::arrival::PreviousTurn>,
    pub retirements_told: Vec<RetirementTold>,
    pub arrivals: Vec<Vec<u64>>,
    pub attachments: crate::config::memory::AttachmentSummaries,
    pub room_message: Option<RoomMessage>,
    pub plan: Option<SummaryPlan>,
    pub recalled: Option<journal::records::Snapshot>,
}

#[derive(Default)]
pub(crate) struct Deferred {
    pub spools: Arc<crate::spools::Live>,
    pub corrupt: Option<CorruptStem>,
    pub follows: Vec<PendingFollow>,
    pub pins: Vec<(TurnId, PinLine)>,
    pub choice: Option<(TurnId, ChoiceLine)>,
    pub record: Option<PostReply>,
    pub opening: Option<(CapturedTurn, dekopon_agent::prompt::FetchReplays)>,
    pub opening_files: Vec<crate::asset::AssetRef>,
    pub memories: Option<String>,
}

pub(crate) fn plan(
    route: &BoundRoute,
    claim: Option<&dekopon_broker_protocol::Attestation>,
) -> Option<SummaryPlan> {
    let summaries = route.memory_knobs.as_ref()?.summaries.as_ref()?;
    Some(SummaryPlan {
        claim: claim.cloned(),
        model: match &summaries.model {
            SummaryModel::Route => route.model.name().to_owned(),
            SummaryModel::Named(name) => name.clone(),
        },
        parts: summaries.parts.clone(),
        max_input_bytes: summaries.max_input_bytes,
    })
}

pub(crate) fn report_policy(route: &BoundRoute) {
    let Some(knobs) = route.memory_knobs.as_ref() else {
        return;
    };
    let summaries = plan(route, None);
    tracing::info!(
        name: "gateway.memory.policy",
        { memory.hot_turns = knobs.hot_turns,
        memory.summaries.parts = knobs.summaries.as_ref().map_or(0, |plan| plan.parts.len()),
        memory.summaries.model = summaries.as_ref().map(|plan| plan.model.as_str()),
        memory.summaries.max_input_bytes =
            summaries.as_ref().map(|plan| plan.max_input_bytes.get()),
        memory.capture.max_item_bytes = knobs.capture_max_item_bytes,
        memory.selection = match knobs.selection {
            crate::config::memory::Selection::Ladder => "ladder",
            crate::config::memory::Selection::Decider(_) => "decider",
        } },
        "gateway.memory.policy"
    );
}

fn pin_dropped(record: RecordId, subject: super::record::Subject, reason: &'static str) {
    tracing::info!(
        name: "gateway.memory.pin.dropped",
        { memory.record.id = record.0.get(),
        memory.pin.reason = reason,
        memory.summary.subject = subject.label() },
        "gateway.memory.pin.dropped"
    );
}

pub(crate) async fn drain(runner: &SessionRunner, deferred: Deferred) -> bool {
    let saved = drain_turn(runner, deferred)
        .instrument(tracing::info_span!("memory.persist"))
        .await;
    runner.assets.finish_publications().await;
    saved
}

struct Persisted {
    key: ConversationKey,
    stem: String,
    access: AssetAccess,
    recalled: Vec<journal::records::Head>,
    appended: Option<journal::records::Header>,
}

impl Persisted {
    fn finish(self, runner: &SessionRunner) {
        if self
            .appended
            .as_ref()
            .is_some_and(|header| header.next_notice.is_some())
        {
            runner.pending_notices.lock().remove(&self.key);
        }
        if let Some(summaries) = runner.summaries.as_ref() {
            summaries.sweep(
                &self.stem,
                &self.access,
                self.recalled
                    .iter()
                    .map(|head| (&head.header, head.asset_lines.as_slice()))
                    .chain(self.appended.iter().map(|header| (header, &[][..]))),
            );
        }
    }
}

pub(crate) fn maintain(
    journal: &journal::Journal,
    summaries: Option<&Sender>,
    stem: &str,
    record: Option<(RecordId, TurnId)>,
    next_asset_id: u64,
) {
    let mut overflowed = Vec::new();
    if let (Some(summaries), Some((record, turn))) = (summaries, record) {
        summaries.admit(
            SlotTask {
                stem: stem.to_owned(),
                record,
                turn,
                part: NonZeroU8::MIN,
                subject: super::record::Subject::Record,
                access: None,
            },
            &mut overflowed,
        );
    }
    let mut requeue = |replacement| {
        if let Some(summaries) = summaries {
            summaries.replace(replacement, &mut overflowed);
        }
    };
    journal.maintain(stem, SystemTime::now(), next_asset_id, &mut requeue);
    if let Some(summaries) = summaries {
        summaries.overflow_all(overflowed);
    }
}

async fn drain_turn(runner: &SessionRunner, deferred: Deferred) -> bool {
    let Deferred {
        spools,
        corrupt,
        follows,
        pins,
        choice,
        record,
        opening: _,
        opening_files: _,
        memories: _,
    } = deferred;
    if record.is_none() {
        for (_, pin) in &pins {
            pin_dropped(pin.record, pin.subject, "turn-not-persisted");
        }
    }
    let journal = runner.journal.as_ref().map(Arc::clone);
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    let span = tracing::Span::current();
    let store = Arc::clone(&runner.assets);
    let summaries = runner.summaries.clone();
    let written = offload(move || {
        tracing::dispatcher::with_default(&subscriber, || {
            let _entered = span.enter();
            let journal = journal?;
            if let Some(corrupt) = corrupt {
                journal.reset(corrupt);
            }
            let reply = record?;
            let PostReply {
                key,
                granted,
                access,
                publication,
                captured,
                next_notice,
                retirements_told,
                arrivals,
                attachments,
                room_message,
                plan,
                recalled,
            } = reply;
            let stem = key.journal_stem();
            let next_asset_id = access.next_asset_id();
            let inventory = store.inventory(&access);
            let (arrivals, pending_end) = match &room_message {
                // A moved room's history merges only without arrivals, and a background import can
                // land between two saved turns, so maintenance must not end pending room files.
                Some(_) => (Vec::new(), 1),
                None => (arrivals, next_asset_id),
            };
            let grant = GrantDigest::of(&granted);
            let planned = plan.is_some();
            let appended = journal.append_turn(
                &stem,
                spools.take_jobs(),
                next_notice,
                retirements_told,
                &journal::Entry {
                    at: SystemTime::now(),
                    grant: &grant,
                    captured: &captured,
                    arrivals: &arrivals,
                    attachments,
                    room_message,
                    plan,
                    inventory: &inventory,
                    next_asset_id,
                },
            );
            drop(spools);
            if let Some(publication) = publication {
                publication.finish_blocking();
            }
            let appended = match appended {
                Ok(appended) => appended,
                Err(error) => {
                    error.report();
                    None
                }
            };
            for (turn, pin) in pins {
                let record = pin.record;
                let subject = pin.subject;
                if appended.is_none()
                    || !matches!(journal.write_pin_for(&stem, pin, turn), Ok(true))
                {
                    pin_dropped(record, subject, "record-gone");
                }
            }
            if let Some((turn, choice)) = choice
                && appended.is_some()
            {
                let _written = journal.write_choice_for(&stem, choice, turn);
            }
            let record = appended
                .as_ref()
                .filter(|_| planned)
                .map(|header| (header.id, header.turn));
            maintain(&journal, summaries.as_ref(), &stem, record, pending_end);
            Some(Persisted {
                key,
                stem,
                access,
                recalled: recalled.map_or_else(Vec::new, |snapshot| snapshot.records),
                appended,
            })
        })
    })
    .await;
    let saved = match written {
        Ok(Some(written)) => {
            let saved = written.appended.is_some();
            written.finish(runner);
            saved
        }
        Ok(None) => false,
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_journal_append_failed",
                class: "task",
                failure = dekopon_core::TaskOutcome::from(error).category()
            );
            false
        }
    };
    if !follows.is_empty() {
        let written = offload(move || {
            for follow in follows {
                follow.write();
            }
        })
        .await;
        if written.is_err() {
            dekopon_core::warn_event!(
                audit.event = "gateway.follow",
                operation = "refused",
                reason = "task",
                "gateway.follow"
            );
        }
    }
    saved
}
