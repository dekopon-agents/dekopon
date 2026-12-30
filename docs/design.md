# Dekopon design

## Constitution

Dekopon has three goals, in priority order. A change is judged by which goal it serves. A subsystem
that serves none is a candidate for deletion, however well built.

1. **Credentials the agent never holds.** The agent never holds a credential dekopon uses for it. It
   can name one and can't read one. Provider credentials stay in the broker, out of the model, shell,
   gateway, wire protocol, provider memory and telemetry. The broker's own HTTP engine adds a
   credential after the provider has built its request. The endpoint you authorize receives it, so
   you're trusting that endpoint.
2. **One trace per message.** From the telemetry store an operator can reconstruct a run: the
   message and its sender, prompts and answers, the script, each command and its output, every
   decision, provider input and output, and HTTP egress, all under the message's W3C trace id.
   Secret values and the daemons' own credentials are left out. Recording is best effort: a reply
   never waits for it.
3. **Extensible through Wasm providers.** Capabilities come from components outside this repository,
   each with a manifest and command words, run under the owner's constraints. Nothing in this tree
   grows to add one.

### Non-goals

These are never reasons to keep or add code.

- **Idempotency, exactly-once, duplicate-effect defense, automatic command retries.** A failed
  command goes back to the model, which decides whether to try again. The client may retry a model
  call whose output nobody saw. When a turn resumes after a stop or crash, the agent decides what to
  repeat. The gateway never retries a command on its own.
- **Reconciliation, quarantine, tamper detection.** A failing operation stops at once, leaves one
  trace record and has a reset path. Detection that can't fix anything isn't built.
- **Protection from an authorized endpoint that transforms what it received.** The broker refuses a
  response that carries the raw credential, but you must trust the endpoint not to re-encode it.
- **End-user privacy from the operator.** The operator can read what people tell an agent; telemetry
  has no metadata-only mode.
- **Protection from a compromised host, root, or a hostile process under the broker's UID.**
- **Claiming Wasmtime is a production sandbox.**

## Why two processes and two UIDs

The gateway reads chat messages from strangers and runs the model loop. In one process with the
broker, a single memory bug there would reach every login, whatever the types forbid. Apart, a
gateway that's been broken into still gives away its chat tokens, its model keys, its history and
its right to say who is speaking, but it can't read a provider's login or widen a limit. That's why
CI keeps the broker's, the policy's and the HTTP host's code out of the gateway, and the model
loop's out of the broker.

## Trace as audit

There is no separate audit store, because it would be a second copy of the same sensitive data. The
broker's decisions are records in the message's trace, so whoever can read the telemetry store can
read every conversation.

Records can be missing. A full queue drops them so that no reply waits, and what an exporter fails
to send is gone. Some are short on purpose: a provider's input and output streams keep their first 4
KiB, and a web request its address and sizes, not its headers or body.

## Keyless model access for outside VMs

Anything in a VM can print a key that's there. So a coding agent in a Firecracker VM gets none: its
launch script points the model's base URL (`ANTHROPIC_BASE_URL` for Claude Code) at the jail around
the VM, and only the jail can reach the proxy that adds the key. The proxy runs in the gateway,
which holds the model keys already, and keeps the broker free of models. The [security
model](security-model.md#the-guest-model-proxy-trusts-the-jail-to-name-its-vm) says what it trusts.

### Token budgets

An agent's own calls and those from its VMs share one budget. All input counts, cached or not, and
coding agents send their whole context again with every call, so size a budget for that.

Each call reserves an estimate first, so that calls running side by side can't all pass the same
check. Estimates left over from a crash stay charged, because the vendor may have billed those
calls. A job stopped by its budget gets one more call to report what it has, so a budget can be
overshot.

## Accepted implementation decisions

- **Startup complains; invocation enforces.** The broker's strict setting chooses whether
  configuration naming an absent capability refuses startup. Either way, a capability with no
  constraint set is denied before Cedar runs, and that refusal is the control. A policy naming an
  unloaded capability keeps the name as a phantom instead of losing the policy: dropping a grant
  written `action in [a, b]` because `b` isn't loaded would revoke `a` too. An undeclared principal
  is always fatal. Principals come from owner configuration, so a missing one is a typo.
- **Host imports only for what a sandbox can't have,** such as egress, storage, time and entropy.
  Parsers, SQL engines and dataframes compile into the provider that uses them. A host import is
  privileged broker code and a contract every provider links against; compute shipped inside a
  provider versions with that provider.
- **No native runtime plugins.** Broker host services are statically linked, so nothing a provider
  imports can load native code into the process that holds the credentials.
- **An arrival keeps its place in the queue while the broker looks up its sender,** so a refusal
  doesn't reorder the others.
- **`effort` goes to the model's vendor as written.** OpenRouter may translate it, and Bedrock stops
  at `high` when extended thinking is off.
