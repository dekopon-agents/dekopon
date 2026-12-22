# dekopon-storage-host

Stop brokerd. Copy storage as its UID. Keep source retention `keep` for rollback.

Optional `storage.fs.reclaimBudgetBytes` (1–`maxTotalBytes`) lets writes discard idle workspaces,
least recently used first, including unpushed changes.
