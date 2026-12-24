use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{fs_quota::FsConfig, layout::ENTRY_CHARGE};

const TIB: u64 = 1024 * 1024 * 1024 * 1024;
const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StorageLimits {
    pub max_root_bytes: u64,
    pub max_namespace_bytes: u64,
    pub max_file_bytes: u64,
    pub max_open_handles: u64,
    #[serde(default)]
    pub fs: FsConfig,
}

impl Default for StorageLimits {
    fn default() -> Self {
        Self {
            max_root_bytes: 2 * GIB,
            max_namespace_bytes: 64 * MIB,
            max_file_bytes: 16 * MIB,
            max_open_handles: 256,
            fs: FsConfig::default(),
        }
    }
}

// Not part of `StorageLimits`, so no configuration file can set these.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StorageBounds {
    pub read_bytes_per_call: u64,
    pub write_bytes_per_call: u64,
    pub random_bytes_per_call: u32,
    pub lock_timeout: Duration,
    pub finalization_budget: Duration,
}

impl Default for StorageBounds {
    fn default() -> Self {
        Self {
            read_bytes_per_call: 256 * 1024,
            write_bytes_per_call: 16 * MIB,
            random_bytes_per_call: 256,
            lock_timeout: Duration::from_secs(5),
            finalization_budget: Duration::from_secs(5),
        }
    }
}

impl StorageLimits {
    // Every entry is charged `ENTRY_CHARGE`, so a store within `maxRootBytes` never holds more.
    pub(crate) const fn max_entries(&self) -> u64 {
        self.max_root_bytes / ENTRY_CHARGE
    }

    pub fn validate(&self) -> Result<(), StorageConfigError> {
        let positive = [
            ("maxRootBytes", self.max_root_bytes),
            ("maxNamespaceBytes", self.max_namespace_bytes),
            ("maxFileBytes", self.max_file_bytes),
            ("maxOpenHandles", self.max_open_handles),
        ];
        if let Some((field, _)) = positive.into_iter().find(|(_, value)| *value == 0) {
            return Err(StorageConfigError::Zero { field });
        }

        let ceilings = [
            ("maxRootBytes", self.max_root_bytes, TIB),
            ("maxNamespaceBytes", self.max_namespace_bytes, GIB),
            ("maxFileBytes", self.max_file_bytes, 256 * MIB),
            ("maxOpenHandles", self.max_open_handles, 4_096),
        ];
        if let Some((field, value, maximum)) = ceilings
            .into_iter()
            .find(|(_, value, maximum)| value > maximum)
        {
            return Err(StorageConfigError::AboveCeiling {
                field,
                value,
                maximum,
            });
        }

        let relationships = [
            (
                self.max_file_bytes <= self.max_namespace_bytes,
                "file <= namespace",
            ),
            (
                self.max_namespace_bytes <= self.max_root_bytes,
                "namespace <= root",
            ),
        ];
        if let Some((_, relationship)) = relationships.into_iter().find(|(valid, _)| !valid) {
            return Err(StorageConfigError::Relationship { relationship });
        }
        self.fs.validate()
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum StorageConfigError {
    #[error("storage field {field} must be greater than zero")]
    Zero { field: &'static str },
    #[error("storage field {field} value {value} exceeds compile-time ceiling {maximum}")]
    AboveCeiling {
        field: &'static str,
        value: u64,
        maximum: u64,
    },
    #[error("invalid storage relationship: {relationship}")]
    Relationship { relationship: &'static str },
    #[error("storage.fs maxBytes {max_bytes}{} exceeds maxTotalBytes {max_total_bytes}", OverrideFor(agent.as_deref()))]
    PoolCapOverTotal {
        agent: Option<String>,
        max_bytes: u64,
        max_total_bytes: u64,
    },
    #[error("storage.fs perPool.maxFileBytes {max_file_bytes} exceeds maxBytes {max_bytes}{}", OverrideFor(agent.as_deref()))]
    FileCapOverPoolCap {
        agent: Option<String>,
        max_file_bytes: u64,
        max_bytes: u64,
    },
    #[error("storage.fs overrides name agent {agent} more than once")]
    DuplicateOverride { agent: String },
    #[error("storage.fs has {} conflicts: {}", .0.len(), Joined(.0))]
    Conflicts(Vec<StorageConfigError>),
}

struct Joined<'a>(&'a [StorageConfigError]);

impl std::fmt::Display for Joined<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, conflict) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str("; ")?;
            }
            write!(f, "{conflict}")?;
        }
        Ok(())
    }
}

struct OverrideFor<'a>(Option<&'a str>);

impl std::fmt::Display for OverrideFor<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(agent) => write!(f, " of the override for {agent}"),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StorageLimits;

    #[test]
    fn retired_gc_recovery_and_quarantine_keys_are_unknown() {
        let defaults = StorageLimits::default();
        let valid = serde_json::to_value(&defaults).expect("serialize defaults");
        assert_eq!(
            serde_json::from_value::<StorageLimits>(valid.clone()).expect("valid defaults"),
            defaults
        );
        for key in [
            "startupMaxTransactions",
            "retiredGenerationGraceMs",
            "retiredGenerationTtlMs",
            "inactiveNamespaceTtlMs",
            "gcIntervalMs",
            "gcMaxNamespacesPerPass",
            "gcMaxBytesPerPass",
            "maxQuarantinedNamespaces",
            "maxNamespaces",
            "maxFilesPerNamespace",
            "maxHandlesPerInvocation",
            "maxHostCallsPerInvocation",
            "maxReadBytesPerCall",
            "maxReadBytesPerInvocation",
            "maxWriteBytesPerCall",
            "maxWriteBytesPerInvocation",
            "maxEntropyBytesPerCall",
            "maxEntropyBytesPerInvocation",
            "lockTimeoutMs",
            "finalizationBudgetMs",
            "maxActiveInvocations",
            "startupMaxEntries",
        ] {
            let mut value = valid.clone();
            value
                .as_object_mut()
                .expect("limits object")
                .insert(key.to_owned(), 1.into());
            let error =
                serde_json::from_value::<StorageLimits>(value).expect_err("retired key refused");
            assert!(
                error
                    .to_string()
                    .contains(&format!("unknown field `{key}`")),
                "{error}"
            );
        }
    }

    #[test]
    fn defaults_are_composed() {
        StorageLimits::default()
            .validate()
            .expect("defaults validate");
    }
}
