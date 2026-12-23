# dekopon-storage-host

Stop brokerd. Copy storage as its UID. Keep source retention `keep` for rollback.

Past `storage.fs.reclaimBudgetBytes`, writes discard idle workspaces, least recently used first,
including unpushed changes; `0` turns this off. A returning agent is told.
