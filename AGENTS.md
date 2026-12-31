# Guidance for coding agents

Dekopon runs self-hosted AI agents through Wasm providers. The model proposes; a separate broker
authorizes and executes provider effects.

This file and the documents it links are the whole contract. A cloud agent in a bare checkout has no
owner memories, machine instructions or sibling repositories, and needs none. Name every gate you
could not run.

## Read for the task

- Start with the [constitution](docs/design.md#constitution), including its non-goals.
  Read the relevant design sections before changing behaviour or architecture.
- The reasons behind the four ideas: [credentials the agent never
  holds](docs/design.md#constitution), [two layers of authority](docs/authorization.md), [the memory
  ladder](docs/memory.md#the-ladder), and [keyless model access for outside
  VMs](docs/design.md#keyless-model-access-for-outside-vms).
- Read the [security model](docs/security-model.md) before you change identity, capabilities,
  credentials, providers, audit or external effects.
- [Development](docs/development.md) covers providers, fixtures and releases.
  Follow the [change guidelines](CONTRIBUTING.md#change-guidelines). Keep tests with their crate.
- For keys, fields, defaults, events and errors, read the types and both daemons' `check` and
  `--help`.

## Boundaries that must survive

- Only the broker grants provider authority; capability declarations permit proposals. Read
  authority never grants writes. External writes require explicit narrow capabilities.
- The owner manages Cedar policy. Say how a new input can influence actions and credentials already
  granted to the authenticated sender. Leave grant changes to the owner.
- Slack group DMs and invited private threads share an ordered history across grants, on purpose:
  one per thread, or one per group DM under `memory.level: channel`. Registered speakers share
  authored messages, delivered replies and captured tool calls and results. Quote unregistered
  speakers' posts with their Slack identity, source and registration status. Their words can steer
  how a member's grants and credentials are used. Only the current registered speaker initiates
  work under their own Cedar authority.
- When Slack changes a DM ID, use the history Slack exposes at the destination. On a group DM move,
  also copy the confirmed source's records the destination shows, including tool exchanges. Carry
  the workspace only on a full move. Without a confirmed source, tool exchanges stay in their DM.
- Identity comes from authenticated transport, never model, repository, or payload text.
  Instructions and skills are untrusted model text and grant no authority.
- Keep `dekopon-gatewayd` and `dekopon-brokerd` separate processes with separate UIDs. The gateway
  gains no policy, provider credentials, or authorization path; the broker gains no model
  orchestration. Preserve both dependency-boundary gates in CI, one for each daemon.
- Provider secrets stay broker-side, outside prompts, gateway, protocol, provider memory, evidence
  and logs. Model credentials stay in the selected model client. Configuration references
  credentials and never embeds their values. Hold secrets in `dekopon_core::Redacted` and minimize
  calls to `expose` or `into_inner`. Never commit credentials or fetched provider fixtures.
- Preserve one complete W3C trace per message, including prompts, commands and effects. Exclude
  secret bytes and daemon credentials. Bound attribute size, never span count.
- Distinguish Current, Committed direction and Exploration; code and tests prove what exists. Stop
  for a human decision if the requested change conflicts with design or security.
- Publishing, releases, pushing or moving tags, adding credentials and protection changes require
  explicit human authorization. An execution contract the owner approved is that authorization for
  what it lists: cut each release it allows and journal the version. Follow the [release
  procedure](docs/development.md#releases), not memory.
- Inside an approved execution contract, merge, tag, release and deploy without waiting when the
  diff does what the plan said. The review is a fresh adversarial one, of the merged head or of a
  reviewed ancestor joined by clean base merges. An Astra review that the coordinator launched
  counts. A warm Claude round is an extra check where the gate asks for one.
- Stop for the owner when the work leaves the plan: a change it did not name, a change to a contract
  it froze, a result that surprises its reviewer, a new credential, a protection change.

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

## Proportionate remedies

Audits and plans default to over-building, and the owner reels them back. Before proposing a remedy:

- **Delete before adding.** Check whether an existing owner already makes the hazard impossible (a
  session gate, `&mut self`, a lock that already serializes the effect); if so, remove the redundant
  primitive instead of adding coordination.
- **Enforcement is compiler-native only:** `clippy.toml` `disallowed-*` with a `reason`, a site
  `#[expect(..., reason)]`, workspace lints. No CI checker scripts, grep gates, exception
  registries, negative-fixture suites or per-boundary inventory docs. The exceptions are the
  dependency-boundary gates and the file limit in `docs/`. A report-only workflow that never fails a PR
  is not a checker script.
- **Fail fast, with one detailed trace record and a reset path.** No quarantine, integrity MACs or
  detection that cannot fix anything ([non-goals](docs/design.md#non-goals)).
- **Calibrate severity to the reference deployment:** the maintainer's Raspberry Pi, a small ARM64
  box for integration, development and everyday utility, used by a few trusted people. Owner-only
  and dev-only paths are P3; a process-killing input is P1 whatever the path.
- **Compatibility is a constraint only when the owner set it.** Everything is pre-1.0; breakage in
  core and providers is expected. Before designing around a break, ask what the break would delete.
  The chat journal is the exception: an older gateway deletes every history that holds an entry it
  can't read, so a new entry kind needs a good reason, and its `Changelog:` line gives it.
- **Fix it where it runs first.** A defect found in the chart is fixed in the deployment's values
  first; the chart fix goes into the next release.
- **Recommend; don't enumerate.** Bring one proposal plus the few decisions only the owner can make.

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
  ([Wire formats](#wire-formats)).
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

## Change and verify

- **Nothing personal ships.** Code, examples, docs, prompts and chat text name no real person,
  workspace, org, host, path or ID from the reference deployment. Use placeholders (`alice`,
  `t0123abc`, `/home/you`, `example.internal`) and write chat text for any operator.
- Confirm the root, branch and status. Start follow-ups from current main. Preserve unrelated work
  and artifacts. Check disk before expensive builds. Never delete active builds or another
  owner's artifacts.
- The reference Pi runs [memory-optimized Wasmtime](docs/development.md#memory-optimized-wasmtime)
  on ARM64. Stock Wasmtime remains the default elsewhere.
- Never edit `CHANGELOG.md` in a PR; write `Changelog: <Category>: <text>` lines in commit messages
  ([how](CONTRIBUTING.md#change-guidelines)). `Fixed` is only for bugs in released code.
- Update companion tests and examples. An example config the change touches still starts, or is
  deleted. When a CI gate changes, update the sentence describing it.
- Keep WIT mirrors byte-identical and bump changed published contracts. Rebuild generated Wasm
  with the pinned scripts. Regenerate lockfiles with Cargo. Preserve WIT doc comments as part of
  the published contract.
- Start with `git diff --check`, then the applicable [validation](docs/development.md#validation).
  When a gate needs fixtures, run `ci/fetch-external-provider-components.sh examples/providers`.
  Refetch after a fixture bump before bisecting.
- Before a push, run CI's own steps for what you touched, with `--locked`. Root Cargo commands do
  not cover the [provider workspaces](docs/development.md#provider-contract-or-host). Markdown-only
  work runs the word-budget step of the `docs` job in `.github/workflows/ci.yml`, which warns on
  excess words. Also run Rust checks for Markdown that Rust tests read (`READ_BY_RUST` in
  `.github/scripts/classify_ci_changes.py`).
- For Rust changes include rustdoc with `-D warnings` and `cargo deny`. For SDK or WIT changes
  rebuild and byte-compare the checked components.
- A wire-format, WIT or config-key change fixes the ship order before the code does: enumerate every
  consumer at its *deployed* version, verify each claim against the real artifact (the binary's
  imports, a decode of real data), and write the order into the PR.
- After a change to package metadata, dependencies or include lists, run `cargo package --workspace
  --locked` from a clean tree: CI packages with `--no-verify`. After a workflow change, run
  `actionlint`: CI doesn't.
- Keep the `Co-Authored-By:` and `Claude-Session:` trailers your harness adds. Model and session
  names go nowhere else.
- Read a repository's tags and release commits before you trust what its README says about
  releasing or rely on its automation.
- A fleet re-pin moves every exact pin a provider carries, not only `dekopon-provider-*`: providers
  also pin `dekopon-core`, `-capability`, `-broker`, `-broker-protocol` and `-broker-host` at the
  workspace version.
- A provider that isn't essential does not hold up a fleet rollout. Ship without it and journal what
  blocked it.
- A provider named like an interface it imports takes a distinct package name
  (`dekopon:asset-provider` beside `dekopon:asset`).
- On macOS, a Wasm build of a provider that links zstd needs `AR_wasm32_unknown_unknown` set to
  `llvm-ar`. The system `ar` writes an empty archive. Linux CI is unaffected.
- Verify a provider release by its release assets: the shared workflow attests the Wasm and SBOM
  files, so `gh attestation verify oci://…` returns 404 by design.
- Report the checks you saw, on the exact head or artifact you tested, and what you didn't check.
  Local tests do not prove deployed behavior or remote CI.
- Required CI and review precede merge
  ([checklist](docs/development.md#before-opening-a-pull-request)). The review is a human's, or
  under an owner-approved plan a fresh adversarial reviewer's, who did not write the change.
  Automated agents never approve their own.

## Documentation

Most changes need none. An agent with the source finds what the code does in under a minute, and a
document that repeats it goes out of date. Write down only what the code can't say, in a line, where
its reader will be. Comments count.

**Write it when it's one of these, and nothing says it yet to the person who needs it,** whether in
the code, `--help`, `check`, an error or an example:

1. **Why**, when somebody sensible would otherwise undo it: what was refused, what breaks, or a
   rule of ours that no check catches.
2. **What we leave open**: what can happen to an operator who trusted us to stop it.
3. **A loss nobody can undo**, before the step that causes it.
4. **Somebody else's product**: a step, permission or limit in Slack, GitHub, AWS or macOS that the
   reader has to act on.
5. **The way in**, for people who don't have the source: what this is, install, first answer,
   upgrade, licence, where to report a hole. Whole, in order, ready to paste, even where the code
   says the same.

Yes: "Comments from strangers wait as quotes, and can steer the next speaker's logins."
No: "Comments from strangers wait as quotes until somebody registered writes."

**Never:** a list, table, example or description of settings, defaults, limits, commands, flags,
errors, events or files; how a feature works; what a release added; what was tested; a version, unless
an older one fails; what the compiler or CI already enforces; the same fact twice.

**Where.**

- True of one place in the code: one sentence there. No `///` or `//!`, except text a program
  prints or a model reads, doctests, `// SAFETY:` and WIT files.
- A setup people copy: a file under `examples/` that a test starts.
- What to type next: `--help`, or the error itself.
- Why this change was made: the commit message.
- The rest: the page that already owns the subject. A feature gets no page or section of its own.

A plugin's README is its way in: what it lets an agent do, a config that runs, what to grant in the
other product, what you found out about that product by trying it, what it leaves open, licence, where
to report a hole. A new command or flag changes nothing in it.

**How long.** One line. When it takes a paragraph, the setting, the error or the help needs the work.

**When your change makes a sentence false,** find it, in tables too. If it's one of the five, an
exception to a rule of ours included, put it right in no more words than it had. If not, it goes. Leave
its neighbours alone.

**In the pull request,** say for each sentence you added who would come to harm without it, and how.
"They wouldn't know about it" isn't harm: take it out.

**A reviewer looks twice.** First at each sentence and comment that was added: quote the ones that
fail and ask for them to go, not to be reworded. Then at the change without its documents: what must
somebody do in another product, or what can they lose or leave open, that nothing tells them? Ask for
that line.

## Rust guidelines

General Rust rules belong in xrl/agents'
[RUST_STYLE.md](https://github.com/xrl/agents/blob/main/RUST_STYLE.md): open the pull request there.
Don't edit the copies here.

These rules set the style for any agent that writes Dekopon's Rust. Where a rule and the surrounding
code disagree, match the code and say so in the PR. Keep the lints in [`Cargo.toml`](Cargo.toml)
and [`clippy.toml`](clippy.toml). Use a site `#[expect(…, reason)]` for an exception.

### Authority

Contract surfaces stop and ask: WIT, wire frames and their fields, config keys and values, chart
values and mounts, what is deleted, the proof-gate invariants. Everything inside a crate is yours,
public crate APIs included: decide, mirror the nearest sibling, and list it in your report under
"Choices I made". Do the same with an ambiguous invariant. A turn that ends with a question and no
code is a failure.

### Errors

Typed variants are what callers match on to refuse; a string can only be printed.

- No `anyhow`, binaries included; a `main` prints a typed error with `dekopon_core::error_chain`.
- No `io::Error` across the broker boundary: carry its `ErrorKind`.
- An error enum has an exhaustive `category()`. Tests and callers match variants, never text.

### Dispatch

A closed enum makes the compiler find every match arm when the next kind arrives.

- Write `enum Source { File { … } }` and match it. A trait needs two implementers today, or a
  backend family the owner named.
- No wildcard arm, `matches!` or `let … else` refusal on an enum this workspace defines; each hides
  the next variant.
- An implementation declares its capabilities once and callers consult that declaration, not a
  branch on the transport's name.

### Tables

Adding a case should add a row, and a string another system reads is a contract.

- Parallel cases become rows and one runner, like brokerd's `const LINTS: &[Lint]`, when that cuts
  net lines and adds no crate.
- A string that leaves the process (wire, Cedar context, dashboards, names) is a hand-written
  exhaustive `match`. Never derive one from a variant's name.
- A documented knob stays, even when no deployment sets it. An undocumented seam with one plug goes:
  a hook no production code calls, a generic with one instantiation.

### Newtypes

Two `u64`s that mean different things must not be swappable: `struct AssetId(u64)`. Text or bytes
that crossed a trust boundary get a newtype only their producer can construct. A size limit is
private to the type whose constructor enforces it, and comes from the implementation's declared
capability, not from a constant that each caller repeats.

### Panics

The broker holds the credentials, so one bad frame must not crash it. No indexing into peer bytes,
and no `expect` on something a peer or a disk can change.

### Bytes

Bytes stream through bounded readers and writers. A whole payload in a `Vec` is the peak that
streaming removed, so never `read` a file to encode it, and don't use `wrap_stream`:
give `reqwest::Body::wrap` a body with an exact `size_hint`.

### Ownership

Own only what you store; a clone that satisfies the borrow checker is a design smell. Encode fixed
lifecycle steps as types or consumed tickets, not a `finished: bool` checked at run time. Use `Arc`
for shared ownership across tasks.

### Async

Use Tokio and write `async fn` in traits, or `-> impl Future<Output = …> + Send` where a spawn
needs it. No `#[async_trait]` or boxed futures in a signature. Await blocking work through
`dekopon_concurrency::offload`.

### Concurrency

Every task, thread, queue and lock has an owner, a bound and a shutdown path. Before adding one,
apply [Delete before adding](#proportionate-remedies). A site
`#[expect(clippy::disallowed_methods, reason = "owner: …; bound: …")]` is the record of both.
`Queue`, `Semaphore`, `Mutex`, `KeyedLock`, `FileLock`, `offload` and `wait` are
`dekopon_concurrency`'s. Tests may lift the concurrency bans at the crate root.

- Tasks go in a `JoinSet` that the owner joins at shutdown.
- Take `Semaphore::try_acquire` **before** spawning, and move the permit into the task. An `offload`
  whose job can outlive its caller carries its permit into the closure.
- Use a named `Mutex` for bookkeeping. Lock, copy out, drop. Never hold a lock across `block_on`,
  network I/O or a channel wait. Use `KeyedLock` in sorted order and `FileLock` for files, both
  with deadlines.
- `watch` for latest state, `oneshot` for one reply, a named `Queue` with its full behaviour chosen
  at construction for the rest. An await that can be slow goes through `wait`.
- `Handle::block_on` only on a blocking thread.
- Enforce peer-claimed lengths without preallocating from them. Deduplicate or evict state kept
  across turns. Give spawned threads, connections and network reads deadlines and exit observers.
- One owner of a terminal race's compare-and-swap, returning a `#[must_use]` result.
- Let native work finish when finishing is correct, such as a token rotation. It needs no
  cancellation machinery.
- A helper that only takes a lock and returns its guard carries `#[track_caller]`, or the counts
  name the helper.

### Dependencies

The workspace already carries the mature crate; wrapping it is one function, re-implementing it is a
second security boundary. A new crate needs a sentence in the PR body.

### Tests

The name states the invariant and the primitives are real; one test per behaviour, not one per
boundary.

- Use real sockets and files, with fake network peers on loopback. Assert order and structure.
  Drive time with Tokio's paused clock. Avoid near-identical tests on either side of a limit.
- Test consumers against a fake capability matrix and run one shared conformance contract for
  every implementation. Give native-only tests native names.
- Assert variants, not messages, and compare parsed `Value`s, not canonicalized bytes. A validation
  test sets up at least two conflicts and expects both to be reported. Check that a failure
  surfaces its cause in the error or log.
- Generate certificates and other assets that expire in the test itself. Never read another
  application's credentials.
- A test named for the real component loads the built artifact and reads its path with `expect`: no
  fallback file, early return or skip. It asserts the request it caused: the full URI with any
  configured prefix, exactly one call, no guest-sent credential. Before claiming coverage, name what
  each harness observes and the payload sizes it ran at.
- An example's `#[cfg(test)]` module runs under `cargo test --lib --bins --tests` only when its
  `[[example]]` sets `test = true`.
- A fake that receives `Invoke` reads its frames with `DescriptorStream`, never plain `read(2)`: on
  macOS a passed `SCM_RIGHTS` descriptor stays open in the receiver (Linux closes it), so the pipe
  never sees EOF and the test hangs only on the Mac.

### Telemetry

Use one dotted name (`gateway.exit`) for the tracing event, test and console `message`, exported log
body and event name, and span event. The `info_event!` family takes it as `gateway_exit` and writes
the dots itself.

To follow a run, start with `gateway.message.summary` or `gateway.job.summary`, then its failed
commands and child traces.

A dashboard should never have to parse a string, and the store makes a column of every name.

- Keep attribute names fixed. Put variable keys and values in parallel arrays. Keep numbers numeric.
  No map attributes or JSON inside strings. Use the OpenTelemetry name where one exists.
- A rollup is a log record, which keeps its number types.
- No span stays open for a job's life: the store rejects a span that started over five hours ago.
  Link `job.started` and `job.finished`. The start names the job's trace and `gateway.job` names
  its parent's trace.
- Use `SpanOutcome` for steps. Only `failed`, `timed_out` and `outcome_unknown` turn a span red.
- A provider's argument never changes what is recorded about the provider.

### Wire formats

Providers add events, item types and fields without notice; a client that refuses them breaks on
someone else's deploy.

- An unknown SSE event or response item is skipped with a trace; a known event with a malformed body
  is `ProtocolFailure`.
- Don't pin state to a behaviour that no other client of the same API relies on or test that
  unknown events are fatal.

### Size

The less code a change adds, the less there is to be wrong. Parse into the tight type (`NonZeroU32`)
at the boundary. Redact by substitution (strip controls, replace exact secrets longest-first,
truncate, drop a trailing partial secret when the read was cut), never by blanking the whole body.
Avoid byte budgets on error excerpts, linear scans per item and rescanning a buffer on each chunk.

### Review checklist

How a verifier reads a change against these guidelines. The verifier replaces pre-approval of crate
internals, so never skip or relax it.

**Findings are tagged** with a type and an origin. The type is `contract` (what
[Authority](#authority) says stops and asks, a must-hold of the brief, a P1, [Errors](#errors),
[Panics](#panics) and [Boundaries that must survive](#boundaries-that-must-survive)), `guideline`
(any other rule here, quoted by heading) or `taste`. The origin is `introduced` by this change,
`exposed` (it makes an old defect reachable or worse) or `inherited`. Only an `introduced` or
`exposed` `contract` finding makes the report's last line `FIX REQUIRED` instead of `ACCEPT`, and it
carries `file:line`, the concrete failure and the exact fix. The rest go under `Follow-ups` and
never block.

**Evidence.** A finding names what it saw, not what it suspects: the line that leaks, the
interleaving that races, the missing owner or bound. A claim in the editor's report is checked, and
one about a dependency cites the line in its source at the locked version. Name the existing owner
if it makes a new primitive redundant. Check each new test against [Tests](#tests) and each
assertion the brief requires. Name the change that would make it fail. A test that cannot fail
is a finding. Read every changed comment against [Documentation](#documentation) and flag a
violation as a `guideline` finding for deletion.

**The editor's report** ends with the heading `Choices I made`. Give each place it followed the
brief's intent over its text one line with the sentence it overrode.

**Failures that recur.**

- A discarded error (`map_err(|_| …)`, a bool or `Option` from a multi-cause check) keeps its cause,
  in a returned error that names the failed check or a tracing event with the cause kind or errno
  at the site. Each cause is emitted once.
- Errors are classified on what callers act on, retryable or permanent and executed or not: never
  permanent exhaustion as transient, completed work as timed out, or a clean exit with daemon work
  dead.
- Validation reports every conflict together, then fails; never only the first, never last-wins
  duplicate keys.
- Clients, Wasmtime engines, linkers, compiled components and workers are built once per process or
  session, not per request.
- Every new public item, dependency, config field and error variant has code that reads it in the
  same PR, tests aside ([Tables](#tables)).
- A validator or constant that mirrors an authority shares its definition or has a test that pins
  them equal, and never accepts what the authority rejects.

**The PR reviewer** checks the assembled change without repeating the per-lane review. Look for
duplicated facts across lanes, mismatched interfaces, incomplete deletions, stale docs, missing
`Changelog:` lines, work that grows with a stream and wire parsers that refuse unknown input
from other services.

**Not a finding:** a proposal to add checks, gates, approvals or re-verification, what
[Tables](#tables) or [Proportionate remedies](#proportionate-remedies) keeps, size or line count
alone, or a file that necessarily changes with an allowed one.
