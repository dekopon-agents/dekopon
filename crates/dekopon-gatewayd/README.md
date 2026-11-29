# dekopon-gatewayd

Dekopon's unprivileged half: it routes chat messages to catalog agents, runs the model with a
sandboxed shell, and proposes every capability call to the broker. It holds model keys, never
policy or provider credentials, and gives coding agents in outside VMs keyless model access.

Run `dekopon-gatewayd --help`, and `dekopon-gatewayd check <CONFIG>` before deploying
([guide](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md), [design](https://github.com/dekopon-agents/dekopon/blob/main/docs/design.md)).

## Personal Slack progress

Agents using the mounted `gateway-control` provider can inspect the personal settings table in
a Slack DM with `dekopon settings show`. The response includes field descriptions, authored
defaults, effective values, and override status. Set or reset the progress detail with these commands.

```sh
dekopon settings patch --json '{"set":{"progressDetail":"detailed"}}'
dekopon settings patch --json '{"reset":["progressDetail"]}'
```

The gateway uses the saved value on the next eligible turn. Operators enable the HTTPS control
listener, durable state, and separate broker grants and credential bindings for the read and patch
operations. Apply the gateway upgrade first, then the matching broker and pinned provider, before
granting writes. Run `dekopon-gatewayd control-openapi` to inspect the HTTP contract.
