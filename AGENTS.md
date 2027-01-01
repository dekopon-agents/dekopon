# Guidance for coding agents

Dekopon runs self-hosted AI agents through Wasm providers. The model proposes; a separate broker
authorizes and executes provider effects.

This file and the documents it links are the whole contract. A cloud agent in a bare checkout has no
owner memories, machine instructions or sibling repositories, and needs none. Name every gate you
could not run.

## Read for the task

- Start with the [constitution](docs/design.md#constitution), including its non-goals.
  Read the relevant design sections before changing behaviour or architecture.
- Read the [security model](docs/security-model.md) before you change identity, capabilities,
  credentials, providers, audit or external effects.
- Before you touch a provider, WIT, a generated Wasm file, package metadata, a workflow or a release,
  read its part of [Development](docs/development.md). Follow the [change
  guidelines](CONTRIBUTING.md#change-guidelines). Keep tests with their crate.
- For keys, fields, defaults, events and errors, read the types and both daemons' `check` and
  `--help`.

## Boundaries that must survive

- Only the broker grants provider authority; capability declarations permit proposals. Read
  authority never grants writes. External writes require explicit narrow capabilities.
- The owner manages Cedar policy. Say how a new input can influence actions and credentials already
  granted to the authenticated sender. Leave grant changes to the owner.
- Slack group DMs and invited private threads share an ordered history across grants, on purpose.
  Only the current registered speaker initiates work under their own Cedar authority. Before you
  change history, speakers or a DM's move, read [Slack histories](docs/contracts.md#slack-histories).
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
  what it lists. Before a release, or a merge or deploy under such a contract, read
  [Releases](docs/development.md#releases) and follow it, not memory.
- Stop for the owner when the work leaves the plan: a change it did not name, a change to a contract
  it froze, a result that surprises its reviewer, a new credential, a protection change.

## Committed direction

The owner has decided four things: no rules based on where a call is made, provider output is
streamed, replies come before telemetry, and Kubernetes is the preferred deployment. Read
[what each means](docs/contracts.md#committed-direction) before you design something new, and stop
for a human decision before moving away from one.

## Proportionate remedies

Audits and plans default to over-building, and the owner reels them back. Before proposing a remedy:

- **Delete before adding.** Check whether an existing owner already makes the hazard impossible (a
  session gate, `&mut self`, a lock that already serializes the effect); if so, remove the redundant
  primitive instead of adding coordination.
- **Enforcement is compiler-native only:** `clippy.toml` `disallowed-*` with a `reason`, a site
  `#[expect(..., reason)]`, workspace lints. No CI checker scripts, grep gates, exception
  registries, negative-fixture suites or per-boundary inventory docs. The exceptions are the
  dependency-boundary gates. A report-only workflow that never fails a PR is not a checker script.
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

Before you add or change a name that people or other programs see (a config key, flag, command, wire
field, WIT item, grammar or policy input), read
[Designing contracts](docs/contracts.md#designing-contracts) and bring a design that already fits.
Refuse unknown keys in what a person writes, and name the key. Skip unknown events and fields in what
a service sends. Change a contract in one cutover, in a written [ship
order](docs/contracts.md#ship-order).

## Change and verify

- **Nothing personal ships.** Code, examples, docs, prompts and chat text name no real person,
  workspace, org, host, path or ID from the reference deployment. Use placeholders (`alice`,
  `t0123abc`, `/home/you`, `example.internal`) and write chat text for any operator.
- Confirm the root, branch and status. Start follow-ups from current main. Preserve unrelated work
  and artifacts. Check disk before expensive builds. Never delete active builds or another
  owner's artifacts.
- Never edit `CHANGELOG.md` in a PR; write `Changelog: <Category>: <text>` lines in commit messages
  ([how](CONTRIBUTING.md#change-guidelines)). `Fixed` is only for bugs in released code.
- Update companion tests and examples. An example config the change touches still starts, or is
  deleted. When a CI gate changes, update the sentence describing it.
- Regenerate lockfiles with Cargo.
- Start with `git diff --check`, then the applicable [validation](docs/development.md#validation).
  When a gate needs fixtures, run `ci/fetch-external-provider-components.sh examples/providers`.
  Refetch after a fixture bump before bisecting.
- Before a push, run CI's own steps for what you touched, with `--locked`. Root Cargo commands do
  not cover the [provider workspaces](docs/development.md#provider-contract-or-host).
  Run Rust checks for Markdown that Rust tests read (`READ_BY_RUST` in
  `.github/scripts/classify_ci_changes.py`).
- For Rust changes include rustdoc with `-D warnings` and `cargo deny`.
- Keep the `Co-Authored-By:` and `Claude-Session:` trailers your harness adds. Model and session
  names go nowhere else.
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

These hold in every Rust change. Where a rule and the surrounding code disagree, match the code and
say so in the PR.

### Authority

Contract surfaces stop and ask: WIT, wire frames and their fields, config keys and values, chart
values and mounts, what is deleted, the proof-gate invariants. Everything inside a crate is yours,
public crate APIs included: decide, mirror the nearest sibling, and list it in your report under
"Choices I made". Do the same with an ambiguous invariant. A turn that ends with a question and no
code is a failure.

### Every change

- Errors are typed variants, and callers and tests match variants, never text. No `anyhow`. A
  discarded error keeps its cause, returned or traced once.
- No wildcard arm, `matches!` or `let … else` refusal on an enum this workspace defines. A trait
  needs two implementers today. A parallel case is one more row or variant.
- No indexing into peer bytes, and no `expect` on something a peer or a disk can change.
- Bytes stream through bounded readers and writers, never a whole payload in a `Vec`.
- Validation reports every conflict together.
- Every new public item, dependency, config field and error variant has code that reads it in the
  same PR, tests aside. A new crate needs a sentence in the PR body.
- A test's name states the invariant, and it uses real sockets and files. Write one test per
  behaviour, and know which change would make it fail.

### Open the section your change touches

Each is in [docs/rust.md](docs/rust.md). Read it before you:

- start a task, thread or process, or add a lock, queue, semaphore or timeout: **Concurrency**, **Async**
- add or change a log event, span, attribute or metric: **Telemetry**
- write a test that needs a peer, a clock, a built component or an example: **Tests**
- parse or send what another service defines, or move a payload: **Wire formats**, **Bytes**
- add an error enum, a trait, a table of cases or a string that leaves the process: **Errors**,
  **Dispatch**, **Tables**
- add an ID, a size limit, or a type for text or bytes you don't trust: **Newtypes**, **Ownership**
- redact or cut error text, or rescan a growing buffer: **Size**

### Review checklist

Before you review a change, or hand in your own, read [docs/review.md](docs/review.md): how findings
are tagged, what counts as evidence, the failures that recur and what isn't a finding.
