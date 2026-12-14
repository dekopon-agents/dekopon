use std::{num::NonZeroU8, sync::Arc, time::SystemTime};

use dekopon_agent::memory::CapturedTurn;
use dekopon_core::offload;
use tracing::Instrument as _;

use super::{
    engine::{Sender, SlotTask},
    journal::{self, CorruptStem, Keep},
    record::{ChoiceLine, GrantDigest, PinLine, RecordId, RoomMessage, SummaryPlan, TurnId},
};
use crate::{
    asset::{AssetAccess, AssetSourceRef},
    config::{RecallSource, memory::SummaryModel},
    conversation::ConversationKey,
    follow::PendingFollow,
    routes::BoundRoute,
    session::SessionRunner,
};

pub(crate) struct PostReply {
    pub key: ConversationKey,
    pub granted: Vec<String>,
    pub access: AssetAccess,
    pub publication: Option<crate::asset::Publication>,
    pub captured: CapturedTurn,
    pub arrivals: Vec<Vec<u64>>,
    pub attachments: crate::config::memory::AttachmentSummaries,
    pub keep: Keep,
    pub plan: Option<SummaryPlan>,
    pub recalled: Option<journal::records::Snapshot>,
}

#[derive(Default)]
pub(crate) struct Deferred {
    pub corrupt: Option<CorruptStem>,
    pub follows: Vec<PendingFollow>,
    pub pins: Vec<PinLine>,
    pub choice: Option<ChoiceLine>,
    pub record: Option<PostReply>,
}

pub(crate) fn plan(route: &BoundRoute) -> Option<SummaryPlan> {
    let summaries = route.memory_knobs.as_ref()?.summaries.as_ref()?;
    Some(SummaryPlan {
        model: match &summaries.model {
            SummaryModel::Route => route.model.name().to_owned(),
            SummaryModel::Named(name) => name.clone(),
        },
        parts: summaries.parts.clone(),
        max_input_bytes: summaries.max_input_bytes,
    })
}

pub(crate) fn keep(recall: RecallSource, source: Option<RoomMessage>) -> Keep {
    match recall {
        RecallSource::Journal => Keep::Journal(source),
        RecallSource::None | RecallSource::Platform => Keep::ExchangesOnly,
    }
}

pub(crate) fn report_policy(route: &BoundRoute) {
    let (Some(window), Some(knobs)) = (route.memory.window(), route.memory_knobs.as_ref()) else {
        return;
    };
    let summaries = plan(route);
    tracing::info!(
        event = "gateway_memory_policy",
        recall = match window.recall {
            RecallSource::None => "none",
            RecallSource::Journal => "journal",
            RecallSource::Platform => "platform",
        },
        memory.hot_turns = knobs.hot_turns.get(),
        memory.summaries.parts = knobs.summaries.as_ref().map_or(0, |plan| plan.parts.len()),
        memory.summaries.model = summaries.as_ref().map(|plan| plan.model.as_str()),
        memory.summaries.max_input_bytes =
            summaries.as_ref().map(|plan| plan.max_input_bytes.get()),
        memory.capture.max_item_bytes = knobs.capture_max_item_bytes.get(),
        memory.selection = match knobs.selection {
            crate::config::memory::Selection::Ladder => "ladder",
            crate::config::memory::Selection::Decider(_) => "decider",
        },
        "gateway.memory.policy"
    );
}

fn pin_dropped(record: RecordId, subject: super::record::Subject, reason: &'static str) {
    tracing::info!(
        event = "gateway_memory_pin_dropped",
        memory.record.id = record.0.get(),
        memory.pin.reason = reason,
        memory.summary.subject = subject.label(),
        "gateway.memory.pin.dropped"
    );
}

pub(crate) async fn drain(runner: &SessionRunner, deferred: Deferred) {
    drain_turn(runner, deferred)
        .instrument(tracing::info_span!("memory.persist"))
        .await;
    runner.assets.finish_publications().await;
}

struct Persisted {
    stem: String,
    access: AssetAccess,
    recalled: Vec<journal::records::Head>,
    appended: Option<journal::records::Header>,
}

fn maintain(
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

async fn drain_turn(runner: &SessionRunner, deferred: Deferred) {
    let Deferred {
        corrupt,
        follows,
        pins,
        choice,
        record,
    } = deferred;
    if record.is_none() {
        for pin in &pins {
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
                arrivals,
                attachments,
                keep,
                plan,
                recalled,
            } = reply;
            let stem = key.journal_stem();
            let next_asset_id = access.next_asset_id();
            let mut inventory = store.inventory(&access);
            let pending_end = match &keep {
                Keep::Journal(Some(_)) => {
                    inventory.retain(|asset| {
                        matches!(asset.source, Some(AssetSourceRef::Generated { .. }))
                    });
                    // Room uploads live only in the active room and must survive journal maintenance.
                    1
                }
                Keep::Journal(None) | Keep::ExchangesOnly => next_asset_id,
            };
            let grant = GrantDigest::of(&granted);
            let planned = plan.is_some();
            let appended = journal.append(
                &stem,
                &journal::Entry {
                    at: SystemTime::now(),
                    grant: &grant,
                    captured: &captured,
                    arrivals: &arrivals,
                    attachments,
                    keep,
                    plan,
                    inventory: &inventory,
                    next_asset_id,
                },
            );
            if let Some(publication) = publication {
                publication.finish_blocking();
            }
            let appended = match appended {
                Ok(appended) => appended,
                Err(error) => {
                    tracing::warn!(
                        event = "gateway_journal_append_failed",
                        reason = error.label(),
                        "gateway.journal.append.failed"
                    );
                    None
                }
            };
            for pin in pins {
                let record = pin.record;
                let subject = pin.subject;
                if appended.is_none() || !matches!(journal.write_pin(&stem, pin), Ok(true)) {
                    pin_dropped(record, subject, "record-gone");
                }
            }
            if let Some(choice) = choice
                && appended.is_some()
            {
                let _written = journal.write_choice(&stem, choice);
            }
            let record = appended
                .as_ref()
                .filter(|_| planned)
                .map(|header| (header.id, header.turn));
            maintain(&journal, summaries.as_ref(), &stem, record, pending_end);
            Some(Persisted {
                stem,
                access,
                recalled: recalled.map_or_else(Vec::new, |snapshot| snapshot.records),
                appended,
            })
        })
    })
    .await;
    match written {
        Ok(Some(written)) => {
            if let Some(summaries) = runner.summaries.as_ref() {
                summaries.sweep(
                    &written.stem,
                    &written.access,
                    written
                        .recalled
                        .iter()
                        .map(|head| (&head.header, head.asset_lines.as_slice()))
                        .chain(written.appended.iter().map(|header| (header, &[][..]))),
                );
            }
        }
        Ok(None) => {}
        Err(_) => tracing::warn!(
            event = "gateway_journal_append_failed",
            reason = "task",
            "gateway.journal.append.failed"
        ),
    }
    if !follows.is_empty() {
        let written = offload(move || {
            for follow in follows {
                follow.write();
            }
        })
        .await;
        if written.is_err() {
            tracing::warn!(
                audit.event = "gateway.follow",
                operation = "refused",
                reason = "task",
                "gateway.follow"
            );
        }
    }
}
