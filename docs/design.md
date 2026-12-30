# Dekopon design

Dekopon runs self-hosted AI agents with WebAssembly providers. See [authorization](authorization.md)
and [security limits](security-model.md).

## Constitution

Dekopon has three goals, in priority order. A change is judged by which goal it serves. A subsystem
that serves none is a candidate for deletion, however well built.

1. **Credentials the agent never holds.** The agent never holds a credential dekopon uses for it.
   It can name one and can't read one. Their values
   stay in the broker, out of the model, shell, gateway, wire protocol, provider memory and
   telemetry. The broker's own HTTP engine adds a credential after the provider has built its
   request. The endpoint you authorize receives it, so you're trusting that endpoint.
2. **One trace per message.** From the telemetry store an operator can reconstruct a run: the
   message and its sender, prompts and answers, the script, each command and its output, every
   decision, provider input and output, and HTTP egress, all under the message's W3C trace id. Only
   secret values and the daemons' own credentials are left out. Recording is best effort: a reply
   never waits for it.
3. **Extensible through Wasm providers.** Capabilities come from components outside this
   repository, each with a manifest and command words, run under the owner's constraints. Nothing in
   this tree grows to add one.

### Non-goals

These are never reasons to keep or add code.

- **Idempotency, exactly-once, duplicate-effect defense, automatic command retries.** A failed command
  goes back to the model, which decides whether to try again. The client may retry a model call
  whose output nobody saw. A turn cut by a stop or a crash leaves its record. The agent is told and
  decides; the gateway repeats nothing.
- **Reconciliation, quarantine, tamper detection.** A failing operation stops at once, leaves one
  trace record and has a reset path. Detection that can't fix anything isn't built.
- **Protection from an authorized endpoint that transforms what it received.** The broker refuses a
  response that carries the raw credential, but you must trust the endpoint not to re-encode it.
- **End-user privacy from the operator.** The operator can read what people tell an agent; telemetry
  has no metadata-only mode.
- **Protection from a compromised host, root, or a hostile process under the broker's UID.**
- **Claiming Wasmtime is a production sandbox.**

## Authority flow

1. The chat service authenticates the sender. `dekopon-gatewayd` selects the route's agent and
   opens a broker session naming the sender's subject (`drn:slack:user:t0123abc:u9xyz`).
2. `dekopon-brokerd` checks the peer UID and attestor grant, then
   [maps the subject](authorization.md#subjects-attestation-and-principals) to a principal.
   If Cedar denies permission to prompt that agent, the turn ends before any model call.
3. The model writes one bash script. Each provider command proposes a capability, input and
   optionally a secret's public name. Anyone can propose. Authorization stays with the broker.
4. For every invocation the broker rechecks attestation, requires the owner's constraint set,
   checks Cedar and any secret use, then records its decision. Each approved invocation runs
   in a fresh Wasm store under those constraints. The broker
   [checks each HTTP request](authorization.md#each-outbound-request-is-checked-again) before
   injecting credentials. Provider output streams back to the script.

Decisions never carry over. Replayed conversation informs the prompt and grants nothing.

## Adding an arrival

[Gateway inputs](../crates/dekopon-gatewayd/src/session/arrivals.rs) declare
[timing and attribution](../crates/dekopon-agent/src/arrival.rs).
Queuing through broker lookup preserves order on refusal.

## Why two processes and two UIDs

The gateway parses untrusted chat traffic and runs the model loop. A shared process would let
one memory bug bypass even a type the gateway can't construct (`AuthorizedInvocation`).
With [separate UIDs](security-model.md#current-local-process-boundary), a gateway compromise
exposes chat tokens, model keys, history and attestor privileges. The gateway can't widen
constraints or read [broker policy or provider credentials](security-model.md#what-each-process-holds).

[CI](../.github/workflows/ci.yml) excludes broker, policy and HTTP-host dependencies from the
gateway and agent, shell and config dependencies from the broker.

## Trace as audit

One W3C trace ID links each broker decision, execution and HTTP decision record to its message,
prompt and script. No separate audit store duplicates sensitive data.

The broker logs to the [console](../crates/dekopon-telemetry/src/install.rs) and optionally
[OTLP](../crates/dekopon-telemetry/src/exporter.rs). Neither bounded queue blocks replies.
Full queues drop records. The console later reports its drop count. Exporter failures leave
permanent gaps. Trust the telemetry store with every [prompt and answer](../crates/dekopon-agent/src/prompt.rs).

Enable [`telemetry`](../examples/conditional-write/broker.yaml) in the
[broker](../crates/dekopon-brokerd/src/config.rs) and [gateway](../crates/dekopon-gatewayd/src/config.rs).

## Model effort

Set `effort: high` beside `model` or omit it for the vendor default.
Dekopon sends and records the requested level unchanged.

- `anthropic` → `output_config.effort`
- `chatgptSubscription` → `reasoning.effort`
- `openaiCompatible` → `reasoning_effort`
- `openrouter` → `reasoning.effort`
- `bedrock` → `outputConfig.effort`

OpenRouter may translate levels. Bedrock caps effort at `high` with extended thinking off.
Inherited proxy calls follow the incoming API, including `output_config.effort` for OpenRouter Messages.

## Keyless model access for outside VMs

Anything in a Firecracker VM can print a local key. In the launch script for `claude`, `pi` or
`codex`, set the base URL (`ANTHROPIC_BASE_URL` for Claude Code) to the jail's model host.

Only the [jail's egress gateway](security-model.md#the-guest-model-proxy-trusts-the-jail-to-name-its-vm)
reaches the [model proxy](../crates/dekopon-model-proxy) over mTLS. The proxy runs in the
[gateway](../crates/dekopon-gatewayd/src/proxy.rs), which already holds model keys and keeps
model orchestration out of the broker. It maps the jail's VM identity to an agent, ignores
client tokens and substitutes the agent's model for inherited calls. Before forwarding inference
requests it checks the agent's budget and injects the key.

### Token budgets

Direct and proxied calls share the agent's optional
[token budget](../crates/dekopon-model-token-governor). Each call reserves an estimate so
concurrent calls see it as spent, then settles at reported usage. Count output plus all input,
including the full cached context coding agents resend each time. A job refused partway gets
one final call beyond the limit to report results.

The durable store records each budgeted call across restarts. A crash leaves outstanding
estimates charged because the provider may have billed those calls.

## Accepted implementation decisions

- **Startup complains; invocation enforces.** The broker's strict setting chooses whether
  configuration naming an absent capability refuses startup. Either way, a capability with no
  constraint set is denied before Cedar runs, and that refusal is the control. A policy naming an
  unloaded capability keeps the name as a schema-only phantom instead of losing the policy: dropping
  a grant written `action in [a, b]` because `b` isn't loaded would revoke `a` too. An undeclared
  principal is always fatal. Principals come from owner configuration, so a missing one is a typo.
- **Host imports only for what a sandbox can't have.** Egress, broker storage and assets, time,
  entropy, standard streams and child scripts are host imports. Parsers, SQL engines and dataframes
  compile into the provider that uses them. A host import is privileged broker code and a contract
  every provider links against; compute shipped inside a provider versions with that provider.
- **No native runtime plugins.** Broker host services are statically linked, so nothing a provider
  imports can load native code into the process that holds the credentials.
