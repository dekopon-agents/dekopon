use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

use dekopon_core::AgentId;
use serde::{Deserialize, Serialize};

use crate::StorageConfigError;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
const DEFAULT_RECLAIM_BUDGET_BYTES: u64 = 25 * GIB;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct FsConfig {
    pub max_total_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reclaim_budget_bytes: Option<u64>,
    pub min_free_disk_bytes: u64,
    pub per_pool: PoolLimits,
    pub overrides: Vec<PoolOverride>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PoolLimits {
    pub max_bytes: u64,
    pub max_files: u64,
    pub max_file_bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PoolOverride {
    #[serde(rename = "match")]
    pub matches: OverrideMatch,
    pub max_bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct OverrideMatch {
    pub agent: AgentId,
}

impl Default for FsConfig {
    fn default() -> Self {
        Self {
            max_total_bytes: 40 * GIB,
            reclaim_budget_bytes: None,
            min_free_disk_bytes: 2 * GIB,
            per_pool: PoolLimits::default(),
            overrides: Vec::new(),
        }
    }
}

impl Default for PoolLimits {
    fn default() -> Self {
        Self {
            max_bytes: 250 * MIB,
            max_files: 100_000,
            max_file_bytes: 100 * MIB,
        }
    }
}

impl FsConfig {
    pub fn validate(&self) -> Result<(), StorageConfigError> {
        let pool = self.per_pool;
        let mut conflicts = [
            ("fs.maxTotalBytes", self.max_total_bytes),
            ("fs.perPool.maxBytes", pool.max_bytes),
            ("fs.perPool.maxFiles", pool.max_files),
            ("fs.perPool.maxFileBytes", pool.max_file_bytes),
        ]
        .into_iter()
        .filter(|(_, value)| *value == 0)
        .map(|(field, _)| StorageConfigError::Zero { field })
        .collect::<Vec<_>>();
        if self
            .reclaim_budget_bytes
            .is_some_and(|budget| budget > self.max_total_bytes)
        {
            conflicts.push(StorageConfigError::Relationship {
                relationship: "fs.reclaimBudgetBytes <= fs.maxTotalBytes",
            });
        }
        let mut seen = std::collections::BTreeSet::new();
        for entry in &self.overrides {
            if !seen.insert(entry.matches.agent.as_str()) {
                conflicts.push(StorageConfigError::DuplicateOverride {
                    agent: entry.matches.agent.to_string(),
                });
            }
        }
        let caps = std::iter::once((None, pool.max_bytes)).chain(
            self.overrides
                .iter()
                .map(|entry| (Some(&entry.matches.agent), entry.max_bytes)),
        );
        for (agent, max_bytes) in caps {
            let agent = agent.map(ToString::to_string);
            if max_bytes > self.max_total_bytes {
                conflicts.push(StorageConfigError::PoolCapOverTotal {
                    agent: agent.clone(),
                    max_bytes,
                    max_total_bytes: self.max_total_bytes,
                });
            }
            if pool.max_file_bytes > max_bytes {
                conflicts.push(StorageConfigError::FileCapOverPoolCap {
                    agent,
                    max_file_bytes: pool.max_file_bytes,
                    max_bytes,
                });
            }
        }
        match conflicts.len() {
            0 => Ok(()),
            1 => Err(conflicts.remove(0)),
            _ => Err(StorageConfigError::Conflicts(conflicts)),
        }
    }

    pub(crate) fn reclaim_budget(&self) -> Option<u64> {
        match self.reclaim_budget_bytes {
            None => Some(DEFAULT_RECLAIM_BUDGET_BYTES.min(self.max_total_bytes)),
            Some(0) => None,
            Some(budget) => Some(budget),
        }
    }

    fn ceiling(&self) -> (QuotaLimit, u64) {
        match self.reclaim_budget() {
            Some(budget) if budget < self.max_total_bytes => {
                (QuotaLimit::ReclaimBudgetBytes, budget)
            }
            Some(_) | None => (QuotaLimit::TotalBytes, self.max_total_bytes),
        }
    }

    pub(crate) fn limits_for(&self, agent: &str) -> PoolLimits {
        let max_bytes = self
            .overrides
            .iter()
            .find(|entry| entry.matches.agent.as_str() == agent)
            .map_or(self.per_pool.max_bytes, |entry| entry.max_bytes);
        PoolLimits {
            max_bytes,
            ..self.per_pool
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuotaLimit {
    FileBytes,
    PoolBytes,
    PoolFiles,
    TotalBytes,
    ReclaimBudgetBytes,
    FreeDisk,
}

impl QuotaLimit {
    // These strings reach agents and logs, so each names its `storage.fs` key.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::FileBytes => "perPool.maxFileBytes",
            Self::PoolBytes => "perPool.maxBytes",
            Self::PoolFiles => "perPool.maxFiles",
            Self::TotalBytes => "maxTotalBytes",
            Self::ReclaimBudgetBytes => "reclaimBudgetBytes",
            Self::FreeDisk => "minFreeDiskBytes",
        }
    }

    pub(crate) const fn spans_all_pools(self) -> bool {
        match self {
            Self::TotalBytes | Self::ReclaimBudgetBytes => true,
            Self::FileBytes | Self::PoolBytes | Self::PoolFiles | Self::FreeDisk => false,
        }
    }
}

// For `FreeDisk`, `used` is the free space and `cap` the floor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QuotaRefusal {
    pub limit: QuotaLimit,
    pub used: u64,
    pub cap: u64,
    pub requested: u64,
}

#[derive(Debug)]
pub(crate) struct BrokerLedger {
    used: AtomicU64,
    // Bytes admitted whose writes have not landed: statvfs can't see them yet.
    in_flight: AtomicU64,
    ceiling_limit: QuotaLimit,
    ceiling_bytes: u64,
    min_free_disk_bytes: u64,
    volume: PathBuf,
    #[cfg(test)]
    pub(crate) fake_free: AtomicU64,
}

#[derive(Debug)]
pub(crate) struct PoolLedger {
    used: AtomicU64,
    files: AtomicU64,
    pub(crate) limits: PoolLimits,
}

impl PoolLedger {
    pub(crate) const fn new(limits: PoolLimits, used: u64, files: u64) -> Self {
        Self {
            used: AtomicU64::new(used),
            files: AtomicU64::new(files),
            limits,
        }
    }

    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) fn files(&self) -> u64 {
        self.files.load(Ordering::Acquire)
    }
}

fn try_add(counter: &AtomicU64, amount: u64, cap: u64) -> Result<(), u64> {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = match current.checked_add(amount) {
            Some(next) if next <= cap => next,
            _ => return Err(current),
        };
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(()),
            Err(seen) => current = seen,
        }
    }
}

impl BrokerLedger {
    pub(crate) fn new(config: &FsConfig, volume: PathBuf, used: u64) -> Self {
        let (ceiling_limit, ceiling_bytes) = config.ceiling();
        Self {
            used: AtomicU64::new(used),
            in_flight: AtomicU64::new(0),
            ceiling_limit,
            ceiling_bytes,
            min_free_disk_bytes: config.min_free_disk_bytes,
            volume,
            #[cfg(test)]
            fake_free: AtomicU64::new(u64::MAX),
        }
    }

    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) fn headroom(&self) -> u64 {
        self.ceiling_bytes.saturating_sub(self.used())
    }

    fn free_disk(&self) -> rustix::io::Result<u64> {
        #[cfg(test)]
        {
            let fake = self.fake_free.load(Ordering::Acquire);
            if fake != u64::MAX {
                return Ok(fake);
            }
        }
        rustix::fs::statvfs(&self.volume)
            .map(|stat| stat.f_bavail.saturating_mul(stat.f_frsize))
            .inspect_err(|error| crate::trace_io_failure(&(*error).into()))
    }

    pub(crate) fn check_first_spool(
        &self,
        config: &FsConfig,
        agent: &str,
        growth: std::ops::Range<u64>,
        allocation: u64,
    ) -> Result<(), QuotaRefusal> {
        let pool = PoolLedger::new(config.limits_for(agent), 0, 1);
        Self::reserve_entry(&pool)?;
        let snapshot = Self {
            in_flight: AtomicU64::new(self.in_flight.load(Ordering::Acquire)),
            #[cfg(test)]
            fake_free: AtomicU64::new(self.fake_free.load(Ordering::Acquire)),
            ..Self::new(config, self.volume.clone(), self.used())
        };
        snapshot.reserve_growth(&pool, growth)?;
        snapshot.hold_disk(allocation)
    }

    pub(crate) fn reserve_growth(
        &self,
        pool: &PoolLedger,
        growth: std::ops::Range<u64>,
    ) -> Result<(), QuotaRefusal> {
        let bytes = Self::file_growth(pool, growth)?;
        self.reserve_bytes(pool, bytes)
    }

    pub(crate) fn file_growth(
        pool: &PoolLedger,
        growth: std::ops::Range<u64>,
    ) -> Result<u64, QuotaRefusal> {
        let bytes = growth.end.saturating_sub(growth.start);
        if growth.end > pool.limits.max_file_bytes {
            return Err(QuotaRefusal {
                limit: QuotaLimit::FileBytes,
                used: growth.start,
                cap: pool.limits.max_file_bytes,
                requested: bytes,
            });
        }
        Ok(bytes)
    }

    pub(crate) fn reserve_bytes(&self, pool: &PoolLedger, bytes: u64) -> Result<(), QuotaRefusal> {
        if bytes == 0 {
            return Ok(());
        }
        let refusal = |limit, used, cap| QuotaRefusal {
            limit,
            used,
            cap,
            requested: bytes,
        };
        try_add(&pool.used, bytes, pool.limits.max_bytes)
            .map_err(|used| refusal(QuotaLimit::PoolBytes, used, pool.limits.max_bytes))?;
        if let Err(used) = try_add(&self.used, bytes, self.ceiling_bytes) {
            pool.used.fetch_sub(bytes, Ordering::AcqRel);
            return Err(refusal(self.ceiling_limit, used, self.ceiling_bytes));
        }
        Ok(())
    }

    pub(crate) fn check_disk(&self, bytes: u64, reclaimable: u64) -> Result<(), QuotaRefusal> {
        let pending = self.in_flight.load(Ordering::Acquire);
        self.disk_floor(bytes, pending, reclaimable)
    }

    fn disk_floor(&self, bytes: u64, pending: u64, reclaimable: u64) -> Result<(), QuotaRefusal> {
        if self.min_free_disk_bytes == 0 {
            return Ok(());
        }
        let free = self.free_disk();
        if free.is_err()
            || free
                .unwrap_or_default()
                .saturating_add(reclaimable)
                .saturating_sub(pending)
                .saturating_sub(bytes)
                < self.min_free_disk_bytes
        {
            return Err(QuotaRefusal {
                limit: QuotaLimit::FreeDisk,
                used: free.unwrap_or_default().saturating_sub(pending),
                cap: self.min_free_disk_bytes,
                requested: bytes,
            });
        }
        Ok(())
    }

    // Every successful hold must be settled once its write has landed or failed.
    pub(crate) fn hold_disk(&self, bytes: u64) -> Result<(), QuotaRefusal> {
        if bytes == 0 {
            return Ok(());
        }
        let pending = self.in_flight.fetch_add(bytes, Ordering::AcqRel);
        self.disk_floor(bytes, pending, 0)
            .inspect_err(|_| self.settle_disk(bytes))
    }

    pub(crate) fn settle_disk(&self, bytes: u64) {
        self.in_flight.fetch_sub(bytes, Ordering::AcqRel);
    }

    pub(crate) fn release_bytes(&self, pool: &PoolLedger, bytes: u64) {
        pool.used.fetch_sub(bytes, Ordering::AcqRel);
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }

    pub(crate) fn freed(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }

    pub(crate) fn reserve_entry(pool: &PoolLedger) -> Result<(), QuotaRefusal> {
        try_add(&pool.files, 1, pool.limits.max_files).map_err(|used| QuotaRefusal {
            limit: QuotaLimit::PoolFiles,
            used,
            cap: pool.limits.max_files,
            requested: 1,
        })
    }

    pub(crate) fn release_entry(pool: &PoolLedger) {
        pool.files.fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn usage(&self, pool: &PoolLedger, max_call_bytes: u64) -> PoolUsage {
        let used = pool.used();
        let broker_headroom_bytes = self.headroom();
        let (limiting, headroom_bytes) = [
            (
                QuotaLimit::PoolBytes,
                pool.limits.max_bytes.saturating_sub(used),
            ),
            (self.ceiling_limit, broker_headroom_bytes),
            (
                QuotaLimit::FreeDisk,
                self.free_disk()
                    .unwrap_or_default()
                    .saturating_sub(self.in_flight.load(Ordering::Acquire))
                    .saturating_sub(self.min_free_disk_bytes),
            ),
        ]
        .into_iter()
        .min_by_key(|(_, headroom)| *headroom)
        .unwrap_or((QuotaLimit::PoolBytes, 0));
        PoolUsage {
            max_call_bytes,
            used_bytes: used,
            max_bytes: pool.limits.max_bytes,
            files: pool.files(),
            max_files: pool.limits.max_files,
            max_file_bytes: pool.limits.max_file_bytes,
            broker_headroom_bytes,
            headroom_bytes,
            limiting,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PoolUsage {
    pub max_call_bytes: u64,
    pub used_bytes: u64,
    pub max_bytes: u64,
    pub files: u64,
    pub max_files: u64,
    pub max_file_bytes: u64,
    pub broker_headroom_bytes: u64,
    pub headroom_bytes: u64,
    pub limiting: QuotaLimit,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_holds_cannot_spend_the_same_disk_headroom() {
        let chunk = 64 * MIB;
        let config = FsConfig {
            min_free_disk_bytes: GIB,
            ..FsConfig::default()
        };
        let ledger = BrokerLedger::new(&config, PathBuf::new(), 0);
        ledger
            .fake_free
            .store(GIB + chunk + chunk / 2, Ordering::Release);
        ledger.hold_disk(chunk).unwrap();
        let refused = ledger.hold_disk(chunk).unwrap_err();
        assert_eq!(
            (refused.limit, refused.used, refused.requested),
            (QuotaLimit::FreeDisk, GIB + chunk / 2, chunk)
        );
        let pool = PoolLedger::new(PoolLimits::default(), 0, 0);
        assert_eq!(ledger.usage(&pool, 1024).limiting, QuotaLimit::FreeDisk);
        ledger.settle_disk(chunk);
        ledger.hold_disk(chunk).unwrap();
    }

    #[test]
    fn a_full_broker_names_the_setting_that_set_its_ceiling() {
        for (config, name, cap) in [
            (
                r#"{"maxTotalBytes":42949672960}"#,
                "reclaimBudgetBytes",
                25 * GIB,
            ),
            (
                r#"{"reclaimBudgetBytes":1073741824}"#,
                "reclaimBudgetBytes",
                GIB,
            ),
            (r#"{"reclaimBudgetBytes":0}"#, "maxTotalBytes", 40 * GIB),
            (
                r#"{"maxTotalBytes":21474836480}"#,
                "maxTotalBytes",
                20 * GIB,
            ),
            (
                r#"{"maxTotalBytes":26843545600}"#,
                "maxTotalBytes",
                25 * GIB,
            ),
        ] {
            let parsed: FsConfig = serde_json::from_str(config).unwrap();
            parsed.validate().unwrap();
            let ledger = BrokerLedger::new(&parsed, PathBuf::new(), cap);
            ledger.fake_free.store(40 * GIB, Ordering::Release);
            let pool = PoolLedger::new(PoolLimits::default(), 0, 0);
            let refused = ledger.reserve_bytes(&pool, 1).unwrap_err();
            assert_eq!(
                (refused.limit.label(), refused.used, refused.cap),
                (name, cap, cap),
                "{config}"
            );
            let usage = ledger.usage(&pool, 1024);
            assert_eq!(usage.limiting.label(), name, "{config}");
        }
    }
}
