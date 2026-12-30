# dekopon-storage-host

The broker's storage for provider databases and workspaces.

**Unpushed work can be lost.** Past `storage.fs.reclaimBudgetBytes`, writes discard idle workspaces,
least recently used first, including unpushed changes. The broker tells the agent when it returns.
Set the budget to `0` to turn this off.

Stop the broker and run `dekopon-brokerd storage copy` as the broker's user ID. Leave the source's
retention at `keep` so you can roll back.
