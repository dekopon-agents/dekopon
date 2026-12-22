# dekopon-storage-host

Stop the broker and run the storage copy as its UID. Keep source retention set to `keep` for
rollback. See `dekopon-brokerd storage copy --help`.

Set `storage.fs.reclaimBudgetBytes` to a positive byte count up to `maxTotalBytes` to let writes
discard the least recently used idle workspaces, including unpushed changes. Omit it to disable reclamation under pressure.
