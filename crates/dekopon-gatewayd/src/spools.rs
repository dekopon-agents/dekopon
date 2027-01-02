use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock},
    time::{Duration, SystemTime},
};

use dekopon_broker_protocol::{BrokerClient, ClientError, SpoolOperation};
use dekopon_concurrency::Mutex;
use dekopon_core::spool::Receipt;
use tokio::runtime::Handle;
use tracing::Instrument as _;

use crate::journal::Journal;

static LIVE: LazyLock<Mutex<HashMap<String, usize>>> =
    LazyLock::new(|| Mutex::new("spools.live", HashMap::new()));

pub(crate) fn live_ids() -> HashSet<String> {
    LIVE.lock().keys().cloned().collect()
}

pub(crate) struct Live(Mutex<HashMap<String, Option<Receipt>>>);

impl Default for Live {
    fn default() -> Self {
        Self(Mutex::new("spools.pending", HashMap::new()))
    }
}

pub(crate) fn spool_id(value: u128) -> String {
    format!("{value:032x}")
}

impl Live {
    pub(crate) fn keep(
        &self,
        leg: &dyn dekopon_shell::CapabilityInvoker,
        whole: &dekopon_shell::WholeOutput,
    ) -> dekopon_shell::Kept {
        match self.mint() {
            Ok(id) => leg.spool_output(whole, id),
            Err(error) => dekopon_shell::Kept::Failed {
                reason: format!("could not mint spool id ({error})"),
            },
        }
    }

    fn hold(&self, id: &str, receipt: Option<&Receipt>) {
        let mut pending = self.0.lock();
        let marker = pending.entry(id.to_owned()).or_insert_with(|| {
            *LIVE.lock().entry(id.to_owned()).or_default() += 1;
            None
        });
        if let Some(receipt) = receipt {
            *marker = Some(receipt.clone());
        }
    }

    pub(crate) fn pending(output: &dekopon_shell::JobOutput) -> Option<Self> {
        output.saved_receipts().next()?;
        let live = Self::default();
        live.protect_output(output);
        Some(live)
    }

    pub(crate) fn protect_output(&self, output: &dekopon_shell::JobOutput) {
        for receipt in output.saved_receipts() {
            if let Some((id, _)) = receipt.spool() {
                self.hold(id, None);
            }
        }
    }

    pub(crate) fn job(&self, receipt: &Receipt) {
        if let Some((id, _)) = receipt.spool() {
            self.hold(id, Some(receipt));
        }
    }

    pub(crate) fn jobs(&self) -> Vec<Receipt> {
        self.0.lock().values().flatten().cloned().collect()
    }

    pub(crate) fn take_jobs(&self) -> Vec<Receipt> {
        self.0
            .lock()
            .values_mut()
            .filter_map(Option::take)
            .collect()
    }

    pub(crate) fn mint(&self) -> Result<String, getrandom::Error> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes)?;
        let id = spool_id(u128::from_be_bytes(bytes));
        self.hold(&id, None);
        Ok(id)
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        let mut live = LIVE.lock();
        for id in self.0.get_mut().keys() {
            if let Some(owners) = live.get_mut(id) {
                *owners -= 1;
                if *owners == 0 {
                    live.remove(id);
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Reason {
    Forget,
    RecordAge,
    FileAge,
    AgentCap,
    Sweep,
}

impl Reason {
    const fn label(self) -> &'static str {
        match self {
            Self::Forget => "forget",
            Self::RecordAge => "record-age",
            Self::FileAge => "file-age",
            Self::AgentCap => "agent-cap",
            Self::Sweep => "sweep",
        }
    }
}

pub(crate) struct Reclaimer {
    pub client: BrokerClient,
    pub runtime: Handle,
}

pub(crate) struct Stored {
    id: String,
    bytes: u64,
    removal: Option<(Arc<Reclaimer>, Reason)>,
}

impl Drop for Stored {
    fn drop(&mut self) {
        if let Some((owner, reason)) = self.removal.take() {
            owner
                .runtime
                .block_on(remove(&owner.client, &self.id, self.bytes, reason));
        }
    }
}

#[derive(Default)]
pub(crate) struct Markers(HashMap<String, Vec<Arc<Stored>>>);

impl Markers {
    pub(crate) fn retain(&mut self, ids: impl Iterator<Item = (String, u64)>) {
        for (id, bytes) in ids {
            let markers = self.0.entry(id.clone()).or_default();
            let handle = markers.first().map_or_else(
                || {
                    Arc::new(Stored {
                        id,
                        bytes,
                        removal: None,
                    })
                },
                Arc::clone,
            );
            markers.push(handle);
        }
    }

    pub(crate) fn release(
        &mut self,
        ids: &[(String, u64)],
        owner: &Arc<Reclaimer>,
        reason: Reason,
        retired: &mut Vec<Stored>,
    ) {
        for (id, _) in ids {
            if let Some(markers) = self.0.get_mut(id)
                && let Some(handle) = markers.pop()
                && let Ok(mut last) = Arc::try_unwrap(handle)
            {
                self.0.remove(id);
                if !LIVE.lock().contains_key(id) {
                    last.removal = Some((Arc::clone(owner), reason));
                    retired.push(last);
                }
            }
        }
    }

    pub(crate) fn ids(&self) -> HashSet<String> {
        self.0.keys().cloned().collect()
    }
}

async fn remove(client: &BrokerClient, id: &str, bytes: u64, reason: Reason) {
    let span = tracing::info_span!(
        "gateway.spool.remove",
        spool.id = id,
        spool.bytes = bytes,
        spool.reason = reason.label()
    );
    async {
        if let Err(error) = client.manage_spools(SpoolOperation::Remove { id: id.to_owned() }).await {
            dekopon_core::warn_event!(event: "gateway_spool_remove_failed", class: "broker", error: &error, spool.id = id);
        }
    }.instrument(span).await;
}

pub(crate) async fn run(client: BrokerClient, journal: Option<Arc<Journal>>, age: Duration) {
    let mut interval = tokio::time::interval(Duration::from_secs(12 * 60 * 60));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if let Err(error) = sweep(&client, journal.as_ref(), age, SystemTime::now()).await {
            dekopon_core::warn_event!(event: "gateway_spool_sweep_failed", class: "broker", error: &error);
        }
    }
}

pub(crate) async fn sweep(
    client: &BrokerClient,
    journal: Option<&Arc<Journal>>,
    age: Duration,
    now: SystemTime,
) -> Result<(), ClientError> {
    let Some(before) = now.checked_sub(age) else {
        return Ok(());
    };
    let mut after = None;
    loop {
        let entries = client
            .manage_spools(SpoolOperation::List {
                before,
                after: after.clone(),
            })
            .await?;
        let Some(last) = entries.last() else {
            return Ok(());
        };
        if after.as_ref().is_some_and(|cursor| cursor >= &last.id) {
            return Err(ClientError::UnexpectedResponse);
        }
        after = Some(last.id.clone());
        let marked = if let Some(journal) = journal {
            let journal = Arc::clone(journal);
            match dekopon_concurrency::offload(move || journal.spools_in_use()).await {
                Ok(Ok(ids)) => ids,
                Ok(Err(error)) => {
                    dekopon_core::warn_event!(event: "gateway_spool_sweep_failed", class: error.label(), error: &error);
                    return Ok(());
                }
                Err(error) => {
                    dekopon_core::warn_event!(event: "gateway_spool_sweep_failed", class: "task", error: &error);
                    return Ok(());
                }
            }
        } else {
            live_ids()
        };
        for spool in entries {
            if !marked.contains(&spool.id) && spool.modified < before {
                let elapsed = now.duration_since(spool.modified).unwrap_or_default();
                tracing::info!(
                    name: "gateway.spool.stale",
                    { spool.id = spool.id,
                    spool.bytes = spool.bytes,
                    spool.age_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX) },
                    "gateway.spool.stale"
                );
                remove(client, &spool.id, spool.bytes, Reason::Sweep).await;
            }
        }
    }
}
