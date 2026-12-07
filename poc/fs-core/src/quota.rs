//! The `storage.fs` quota: per-pool caps under a broker-wide cap and a free-disk floor.
//!
//! Reservation is a compare-and-swap on atomics, never a lock: a writer that would cross a limit
//! gets a refusal naming the limit and the path, and nothing else waits.

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::path::WsPath;

#[derive(Clone, Debug)]
pub struct FsConfig {
    pub max_total_bytes: u64,
    pub min_free_disk_bytes: u64,
    pub per_pool: PoolLimits,
    pub overrides: Vec<Override>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PoolLimits {
    pub max_bytes: u64,
    pub max_files: u64,
    pub max_file_bytes: u64,
}

/// Matched by agent DRN only (D3).
#[derive(Clone, Debug)]
pub struct Override {
    pub agent: String,
    pub max_bytes: u64,
}

pub const MIB: u64 = 1024 * 1024;
pub const GIB: u64 = 1024 * MIB;

impl FsConfig {
    /// The D1 numbers: 250 MiB per pool, 40 GiB across the broker.
    pub fn d1() -> Self {
        Self {
            max_total_bytes: 40 * GIB,
            min_free_disk_bytes: 2 * GIB,
            per_pool: PoolLimits {
                max_bytes: 250 * MIB,
                max_files: 100_000,
                max_file_bytes: 100 * MIB,
            },
            overrides: Vec::new(),
        }
    }

    /// Conflicts fail at boot.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let pool = self.per_pool;
        if pool.max_bytes > self.max_total_bytes {
            return Err(ConfigError::PoolCapOverTotal {
                max_bytes: pool.max_bytes,
                max_total_bytes: self.max_total_bytes,
            });
        }
        if pool.max_file_bytes > pool.max_bytes {
            return Err(ConfigError::FileCapOverPoolCap {
                agent: None,
                max_file_bytes: pool.max_file_bytes,
                max_bytes: pool.max_bytes,
            });
        }
        for entry in &self.overrides {
            if entry.max_bytes > self.max_total_bytes {
                return Err(ConfigError::OverrideCapOverTotal {
                    agent: entry.agent.clone(),
                    max_bytes: entry.max_bytes,
                    max_total_bytes: self.max_total_bytes,
                });
            }
            if pool.max_file_bytes > entry.max_bytes {
                return Err(ConfigError::FileCapOverPoolCap {
                    agent: Some(entry.agent.clone()),
                    max_file_bytes: pool.max_file_bytes,
                    max_bytes: entry.max_bytes,
                });
            }
        }
        Ok(())
    }

    pub fn limits_for(&self, agent: &str) -> PoolLimits {
        let max_bytes = self
            .overrides
            .iter()
            .find(|entry| entry.agent == agent)
            .map_or(self.per_pool.max_bytes, |entry| entry.max_bytes);
        PoolLimits {
            max_bytes,
            ..self.per_pool
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigError {
    PoolCapOverTotal {
        max_bytes: u64,
        max_total_bytes: u64,
    },
    OverrideCapOverTotal {
        agent: String,
        max_bytes: u64,
        max_total_bytes: u64,
    },
    FileCapOverPoolCap {
        agent: Option<String>,
        max_file_bytes: u64,
        max_bytes: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Limit {
    FileBytes,
    PoolBytes,
    PoolFiles,
    TotalBytes,
    FreeDisk,
}

impl Limit {
    /// The literal table: these strings reach agents and logs.
    pub const fn label(self) -> &'static str {
        match self {
            Self::FileBytes => "perPool.maxFileBytes",
            Self::PoolBytes => "perPool.maxBytes",
            Self::PoolFiles => "perPool.maxFiles",
            Self::TotalBytes => "maxTotalBytes",
            Self::FreeDisk => "minFreeDiskBytes",
        }
    }
}

/// A refused write. `used` and `cap` are in the limit's unit (bytes, or entries for
/// `PoolFiles`; for `FreeDisk`, `used` is the free space and `cap` the floor).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuotaRefusal {
    pub limit: Limit,
    pub path: String,
    pub used: u64,
    pub cap: u64,
    pub requested: u64,
}

impl std::fmt::Display for QuotaRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.limit {
            Limit::FreeDisk => write!(
                f,
                "write to {} refused by {}: {} bytes free, floor {}, needed {} more",
                self.path,
                self.limit.label(),
                self.used,
                self.cap,
                self.requested
            ),
            _ => write!(
                f,
                "write to {} refused by {}: used {} of {}, needed {} more",
                self.path,
                self.limit.label(),
                self.used,
                self.cap,
                self.requested
            ),
        }
    }
}

/// Where the free-disk figure comes from. `Fixed` simulates a nearly full volume.
#[derive(Clone, Debug)]
pub enum FreeSpace {
    Statvfs(PathBuf),
    Fixed(Arc<AtomicU64>),
}

impl FreeSpace {
    pub fn available(&self) -> u64 {
        match self {
            Self::Statvfs(path) => rustix::fs::statvfs(path)
                .map(|stat| stat.f_bavail.saturating_mul(stat.f_frsize))
                .unwrap_or(0),
            Self::Fixed(bytes) => bytes.load(Ordering::Acquire),
        }
    }
}

#[derive(Debug)]
pub struct BrokerLedger {
    pub(crate) used: AtomicU64,
    pub(crate) max_total_bytes: u64,
    pub(crate) min_free_disk_bytes: u64,
    pub(crate) disk: FreeSpace,
    pub(crate) cas_retries: AtomicU64,
}

#[derive(Debug)]
pub struct PoolLedger {
    pub(crate) used: AtomicU64,
    pub(crate) files: AtomicU64,
    pub(crate) limits: PoolLimits,
}

/// Adds `amount` to `counter` unless the sum would exceed `cap`; returns the value seen.
fn try_add(counter: &AtomicU64, amount: u64, cap: u64, retries: &AtomicU64) -> Result<u64, u64> {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = match current.checked_add(amount) {
            Some(next) if next <= cap => next,
            _ => return Err(current),
        };
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(current),
            Err(seen) => {
                retries.fetch_add(1, Ordering::Relaxed);
                current = seen;
            }
        }
    }
}

impl BrokerLedger {
    /// Reserves `bytes` in the pool and the broker, and checks the disk floor.
    pub fn reserve_bytes(
        &self,
        pool: &PoolLedger,
        path: &WsPath,
        bytes: u64,
    ) -> Result<(), QuotaRefusal> {
        if bytes == 0 {
            return Ok(());
        }
        let refusal = |limit, used, cap| QuotaRefusal {
            limit,
            path: path.to_string(),
            used,
            cap,
            requested: bytes,
        };
        try_add(&pool.used, bytes, pool.limits.max_bytes, &self.cas_retries)
            .map_err(|used| refusal(Limit::PoolBytes, used, pool.limits.max_bytes))?;
        if let Err(used) = try_add(&self.used, bytes, self.max_total_bytes, &self.cas_retries) {
            pool.used.fetch_sub(bytes, Ordering::AcqRel);
            return Err(refusal(Limit::TotalBytes, used, self.max_total_bytes));
        }
        let free = self.disk.available();
        if free.saturating_sub(bytes) < self.min_free_disk_bytes {
            self.release_bytes(pool, bytes);
            return Err(refusal(Limit::FreeDisk, free, self.min_free_disk_bytes));
        }
        Ok(())
    }

    pub fn release_bytes(&self, pool: &PoolLedger, bytes: u64) {
        pool.used.fetch_sub(bytes, Ordering::AcqRel);
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }

    pub fn reserve_entry(&self, pool: &PoolLedger, path: &WsPath) -> Result<(), QuotaRefusal> {
        try_add(&pool.files, 1, pool.limits.max_files, &self.cas_retries).map_err(|used| {
            QuotaRefusal {
                limit: Limit::PoolFiles,
                path: path.to_string(),
                used,
                cap: pool.limits.max_files,
                requested: 1,
            }
        })?;
        Ok(())
    }

    pub fn release_entry(pool: &PoolLedger) {
        pool.files.fetch_sub(1, Ordering::AcqRel);
    }

    /// Headroom is the smallest of the three remaining budgets; `limiting` names which.
    pub fn usage(&self, pool: &PoolLedger) -> Usage {
        let used = pool.used.load(Ordering::Acquire);
        let broker_used = self.used.load(Ordering::Acquire);
        let free = self.disk.available();
        let candidates = [
            (Limit::PoolBytes, pool.limits.max_bytes.saturating_sub(used)),
            (
                Limit::TotalBytes,
                self.max_total_bytes.saturating_sub(broker_used),
            ),
            (
                Limit::FreeDisk,
                free.saturating_sub(self.min_free_disk_bytes),
            ),
        ];
        let (limiting, headroom_bytes) = candidates
            .into_iter()
            .min_by_key(|(_, headroom)| *headroom)
            .unwrap_or((Limit::PoolBytes, 0));
        Usage {
            used_bytes: used,
            max_bytes: pool.limits.max_bytes,
            files: pool.files.load(Ordering::Acquire),
            max_files: pool.limits.max_files,
            max_file_bytes: pool.limits.max_file_bytes,
            broker_used_bytes: broker_used,
            broker_max_bytes: self.max_total_bytes,
            headroom_bytes,
            limiting,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Usage {
    pub used_bytes: u64,
    pub max_bytes: u64,
    pub files: u64,
    pub max_files: u64,
    pub max_file_bytes: u64,
    pub broker_used_bytes: u64,
    pub broker_max_bytes: u64,
    pub headroom_bytes: u64,
    pub limiting: Limit,
}
