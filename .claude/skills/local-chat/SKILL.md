---
name: local-chat
description: Try a prompt or config change against a local Dekopon on this Mac, read the answer and follow its trace through both daemon logs.
---

Use the operator's running read-only setup. Work in its private directory.
The paths below match [the starter](../../../examples/native-readonly/render.py).
Write as the requested person of its pretend chat. Anyone running as the gateway user can write as
any of them under their existing broker grants. Leave the people, policy and credentials alone.

```sh
dekopon-gatewayd fauxlack post --from alice --in team '@dekopon shout hello'
```

A new message in a channel starts a thread of its own, with none of the earlier turns: use one for
each prompt you compare. The command prints the thread's id, and `--thread <id>` goes on in it, as
the same person or another. A direct message, `--in dalice`, is one conversation that goes on, and
it needs no mention. Each message to the agent is a real, paid model turn.
`dekopon-gatewayd fauxlack --help` and `fauxlack post --help` cover the people and places, files,
stopping, results that come later and exit codes.

Stderr names your message's trace on a line that begins `trace <id>`. Follow it with
`grep -F -- '<id>' logs/gatewayd.log logs/brokerd.log`, even on failure. A daemon started
without `--log-file` logs to its terminal instead. A person or place the pretend chat doesn't have
is refused at once, without a trace. Keep logs private.

Make the requested edit in `catalog.yaml` or `gatewayd.yaml`. Run
`dekopon-brokerd check broker.yaml && dekopon-gatewayd check gatewayd.yaml`.
Fix any errors before restarting. Follow [the Mac restart steps](../../../docs/deploy.md#one-account)
for the operator's LaunchAgents. Stop the gateway first, start the broker first,
and wait for `dekopon-brokerd probe --socket "$PWD/broker.sock"` to succeed
before starting the gateway. Post the prompt again as a new channel message and compare the two traces.
