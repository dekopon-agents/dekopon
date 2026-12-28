use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, poll_fn},
    path::PathBuf,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use dekopon_concurrency::offload;
use tokio::{task::JoinSet, time::MissedTickBehavior};
use tracing::instrument::WithSubscriber as _;

use crate::{
    BrokerdError, ServerError, ShutdownDeadline,
    secrets::{self, SourceError, oauth2},
};

const TICK: Duration = Duration::from_secs(5 * 60);

enum Retry {
    Seed,
    WhenDue,
}

pub(crate) async fn serve<F, C>(
    server: F,
    catalog: C,
    deadline: ShutdownDeadline,
) -> Result<(), BrokerdError>
where
    F: Future<Output = Result<(), BrokerdError>>,
    C: Fn() -> secrets::ScheduledCatalog,
{
    serve_with_clock(server, catalog, deadline, Arc::new(oauth2::now_seconds)).await
}

pub(crate) async fn serve_with_clock<F, C>(
    server: F,
    catalog: C,
    deadline: ShutdownDeadline,
    now_seconds: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> Result<(), BrokerdError>
where
    F: Future<Output = Result<(), BrokerdError>>,
    C: Fn() -> secrets::ScheduledCatalog,
{
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    serve_with_ticks(server, catalog, deadline, now_seconds, |cx| {
        interval.poll_tick(cx).map(drop)
    })
    .await
}

pub(crate) async fn serve_with_ticks(
    server: impl Future<Output = Result<(), BrokerdError>>,
    catalog: impl Fn() -> secrets::ScheduledCatalog,
    deadline: ShutdownDeadline,
    now_seconds: Arc<dyn Fn() -> u64 + Send + Sync>,
    mut poll_tick: impl FnMut(&mut Context<'_>) -> Poll<()>,
) -> Result<(), BrokerdError> {
    tokio::pin!(server);
    let mut retry = BTreeMap::<PathBuf, (u64, Retry)>::new();
    let mut unreadable = BTreeSet::<PathBuf>::new();
    let mut attempts = JoinSet::<Result<(), SourceError>>::new();
    let mut expiries = secrets::LoginExpiries::default();
    let mut generation: Option<secrets::ScheduledCatalog> = None;
    loop {
        tokio::select! {
            biased;
            result = &mut server => return result,
            _ = poll_fn(&mut poll_tick) => {}
        }
        let current = catalog();
        let new_generation = generation
            .as_ref()
            .is_none_or(|previous| !current.same_generation(previous));
        if new_generation {
            retry.clear();
            unreadable.clear();
            expiries.reload();
        }
        expiries
            .check(&current, &catalog, now_seconds.as_ref())
            .await;
        generation = Some(current.clone());
        let entries = current.entries();
        retry.retain(|record, _| entries.iter().any(|(_, path, _)| path == record));
        unreadable.retain(|record| entries.iter().any(|(_, path, _)| path == record));
        for (drn, path, has_seed) in entries {
            let now = now_seconds();
            let check_seed = match retry.get(&path) {
                Some((until, _)) if now < *until => continue,
                Some((_, Retry::Seed)) => has_seed,
                Some((_, Retry::WhenDue)) | None => new_generation && has_seed,
            };
            let uid = crate::socket::current_uid();
            let record = path.clone();
            let inspected = offload(move || oauth2::due_at(&record, uid)).await;
            let due = match inspected {
                Ok(Ok(due)) => {
                    unreadable.remove(&path);
                    due.is_some_and(|due| due <= now) || check_seed
                }
                Ok(Err(error)) => {
                    if unreadable.insert(path.clone()) && !new_generation {
                        current.mark_record_invalid(&drn);
                        dekopon_core::error_event!(
                            event: "broker_credential_record_invalid",
                            class: error.category(),
                            error: &error,
                            credential = %drn,
                            instruction = "delete the record and provide a new seed"
                        );
                    }
                    false
                }
                Err(error) => {
                    if unreadable.insert(path.clone()) && !new_generation {
                        dekopon_core::error_event!(
                            event: "broker_credential_record_inspection_failed",
                            class: dekopon_core::TaskOutcome::from(error).category()
                        );
                    }
                    false
                }
            };
            if !due {
                continue;
            }
            if !current.same_generation(&catalog()) {
                break;
            }
            attempts.spawn(
                current
                    .refresh(&drn, Arc::clone(&now_seconds))
                    .with_current_subscriber(),
            );
            tokio::select! {
                biased;
                result = &mut server => {
                    let drained = match deadline.get() {
                        Some(until) => tokio::time::timeout_at(until, attempts.join_next()).await.is_ok(),
                        None => { attempts.join_next().await; true },
                    };
                    if !drained {
                        // The endpoint may already have spent this rotation, so the deadline waits for it instead of aborting.
                        while attempts.join_next().await.is_some() {}
                        result?;
                        return Err(BrokerdError::Server(ServerError::ShutdownTimeout));
                    }
                    return result;
                }
                Some(joined) = attempts.join_next() => {
                    match joined.unwrap_or(Err(SourceError::Internal)) {
                        Ok(()) => { retry.remove(&path); }
                        Err(error) => {
                            dekopon_core::warn_event!(
                                event: "broker_credential_scheduled_failed",
                                class: error.category(),
                                error: &error,
                                credential = %drn
                            );
                            let next = if check_seed && error.retry_seed() {
                                Retry::Seed
                            } else {
                                Retry::WhenDue
                            };
                            retry.insert(path, (now.saturating_add(oauth2::retry_seconds()), next));
                        }
                    }
                }
            }
        }
    }
}
