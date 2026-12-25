---
name: local-chat
description: Try a prompt or config change against a local Dekopon on this Mac, read the answer and follow its trace through both daemon logs.
---

Use the operator's running read-only setup. Work in its private directory.
The paths below match [the starter](../../../examples/native-readonly/render.py).
Use the requested subject from the local transport's `allowedSubjects`.
Anyone running as the gateway user can speak as those subjects under their
existing broker grants. Leave the list, policy and credentials alone.

```sh
dekopon-gatewayd chat --as drn:tel:number::15550000001 -c trial-1 'shout hello'
```

Repeat `-c` to continue a conversation, or choose a fresh name to compare prompts without
earlier turns. Each message is a real, paid model turn. `dekopon-gatewayd chat --help` covers
files, commands as they run, background results, stopping and exit codes.

`chat` is always a direct message. For a channel, a thread, a group or a second person, use
`dekopon-gatewayd fauxlack post` and `fauxlack read`; `dekopon-gatewayd fauxlack --help` starts there.

Stderr names your message's trace on a line that begins `trace <id>`. Follow it with
`grep -F -- '<id>' logs/gatewayd.log logs/brokerd.log`, even on failure. A daemon started
without `--log-file` logs to its terminal instead. A local list refusal stops at the gateway.
Keep logs private.

Make the requested edit in `catalog.yaml` or `gatewayd.yaml`. Run
`dekopon-brokerd check broker.yaml && dekopon-gatewayd check gatewayd.yaml`.
Fix any errors before restarting. Follow [the Mac restart steps](../../../docs/deploy.md#one-account)
for the operator's LaunchAgents. Stop the gateway first, start the broker first,
and wait for `dekopon-brokerd probe --socket "$PWD/broker.sock"` to succeed
before starting the gateway. Send again under a fresh `-c` and compare the two traces.
