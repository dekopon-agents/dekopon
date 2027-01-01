# Contracts and direction

The reasons behind the four ideas: [credentials the agent never
holds](design.md#constitution), [two layers of authority](authorization.md), [the memory
ladder](memory.md#the-ladder), and [keyless model access for outside
VMs](design.md#keyless-model-access-for-outside-vms).

## Committed direction

The owner has decided these. Design new work to fit them, and stop for a human decision before
moving away from one.

- **No rules based on where a call is made.** Anything that can run may be called at any depth: from
  a model's script, a provider, a nested provider or a job. The limits are memory, time, output and
  the turn's call budget, shared by the whole tree of calls. The broker authorizes every invocation
  for the person and agent, including probes.
- **Provider output is streamed.** A provider's output is its stdout. No contract offers a returned
  value beside a stream, a buffered call beside a streaming one, or a shim for the previous epoch.
- **Replies come before telemetry.** Traces should be complete, but a full queue drops records and
  counts them, and nothing in a serving path waits on an exporter.
- **Kubernetes is the preferred deployment.** The Mac path serves people moving from OpenClaw or
  Hermes. The README and the website's `/deploy/` link both before their first section, Kubernetes
  first.

## Designing contracts

The owner designs names, config keys, grammars and policy as follows. Bring a design that already
fits.

- **Words.** A *conversation* is what an agent remembers together. A *turn* runs from a message to
  its reply. A *step* is one model call and its tools. A *session* is only what another party opens
  and closes by that name, such as a VM's or Slack's. Many `Session*` types here mean a turn:
  rename one when you're changing it anyway, never in a sweep.
- **Use familiar formats.** Prefer one engineers already know (colon-delimited, ARN-style names; `*`
  as a whole-field wildcard) over a private grammar that needs escapes.
- **Humans first.** What people type and paste must work: accept mixed case and normalize, keep a
  service's own ids verbatim, default to readable names, and make stable numeric ids an opt-in.
- **Refuse unknown keys** in what a person writes unless a documented compatibility need overrides
  that rule. Name the key in the error. Skip unknown events and fields in what a service sends
  ([Wire formats](rust.md#wire-formats)).
- **Keep only fields that something checks.** A field or label that nothing checks is clutter;
  delete it.
- **Say it once, where it belongs.** Constraint sets and the secret map say how, Cedar says who. A
  design that restates config in policy, or repeats a key on every capability, is not done.
- **Safe defaults, opt-in paranoia.** The common case needs no grant or declaration, and who sees
  what on a deployment is the operator's concern. A setting does what it says for everything it
  covers: no warning, confirmation or narrower reach of your own, and no asking whether an operator
  may have it. Let operators narrow or open access. Tell them what a setting exposes and how
  injected text could use it. No setting exposes a credential. Gate only the act that carries
  authority, such as a model naming a secret.
- **Decide now what would force a rewrite; ignore what would not.** Settle the foreseeable changes
  that would break a format, and cut speculative gates and checks.
- **Fail forward in one move.** Prefer a reset over supporting two spellings forever, a single
  cutover over a period of reading both formats, and one release over several.
- **Explain the mechanism before asking.** Show real config before and after and what each field
  does; the owner decides from examples, not abstractions.

## Ship order

A wire-format, WIT or config-key change fixes the ship order before the code does: enumerate every
consumer at its *deployed* version, verify each claim against the real artifact (the binary's
imports, a decode of real data), and write the order into the PR.

## Slack histories

These are [boundaries that must survive](../AGENTS.md#boundaries-that-must-survive).

- Slack group DMs and invited private threads share an ordered history across grants, on purpose:
  one per thread, or one per group DM under `memory.level: channel`. Registered speakers share
  authored messages, delivered replies and captured tool calls and results. Quote unregistered
  speakers with a stable label per history, source and registration status. Their words can steer
  how a member's grants and credentials are used. Only the current registered speaker initiates
  work under their own Cedar authority.
- When Slack changes a DM ID, use the history Slack exposes at the destination. On a group DM move,
  also copy the confirmed source's records the destination shows, including tool exchanges. Carry
  the workspace only on a full move. Without a confirmed source, tool exchanges stay in their DM.
