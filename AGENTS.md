# Guidance for coding agents

Dekopon runs self-hosted AI agents through Wasm providers.
The model proposes; a separate broker authorizes and executes provider effects.

## Read for the task

- Start with the [constitution](docs/design.md#constitution), including its non-goals.
  For behavior or architecture changes, read the relevant design sections.
- Find source and tests in the crate that owns the behavior; [development](docs/development.md)
  covers what spans workspaces.
- Read relevant [security model](docs/security-model.md) sections before changing identity,
  capabilities, credentials, providers, audit, or external effects.
- The code is the reference for keys, fields, defaults, events and errors: read the types,
  `dekopon-gatewayd check`, `dekopon-brokerd check` and `--help`, not a doc.
- Follow [CONTRIBUTING.md](CONTRIBUTING.md#change-guidelines) for implementation conventions.
- Write documentation only under the [Documentation](#documentation) rules, then make what survives
  clear with the [`succinct-docs` skill](.claude/skills/succinct-docs/SKILL.md).
- This file and the documents it links are the whole contract. A cloud agent in a bare checkout has
  no owner memories, machine instructions or sibling repositories, and needs none: fetch what a
  gate needs (`ci/fetch-external-provider-components.sh`), and name every gate you could not run.

## Where things are

- gatewayd (`crates/dekopon-gatewayd/src`): `lib.rs` boot, `gateway.rs` generation swap and reload,
  `wake.rs` and `wake/store.rs`, `session.rs`, `memory/`, `transport/`, `config.rs`. brokerd
  (`crates/dekopon-brokerd/src`): `lib.rs` boot, `secrets.rs` and `secrets/`, `refresh_scheduler.rs`,
  `reaper.rs`, `provider_manager.rs`. Compiled-component cache: `crates/dekopon-broker-host/src/cwasm.rs`.
  Chart: `charts/dekopon/templates/deployment.yaml` and `values.yaml`.
- gatewayd tests: one file per topic in `crates/dekopon-gatewayd/src/tests/`; shared helpers (dispatcher,
  scripted model, recording drivers, stub broker, HTTP and Slack socket mocks) in `src/tests/support/`.
- Never read these whole; `git grep -n`, then `sed -n` the range: `CHANGELOG.md`,
  `crates/dekopon-agent/src/prompt.rs`, `crates/dekopon-broker/src/lib.rs`,
  `crates/dekopon-gatewayd/src/{config,session,asset,transport/slack}.rs`, `crates/dekopon-shell/src/interp.rs`,
  `Cargo.lock`. Each is over 140 KB.

## Boundaries that must survive

- Only the broker grants provider authority; capability declarations permit proposals.
  Read authority never grants writes. External writes require explicit narrow capabilities.
- The owner manages Cedar policy. Explain how new inputs can influence actions and credentials
  already granted to the authenticated sender. Leave grant changes to the owner. Effect and risk
  labels do not add a separate authorization class or confirmation step.
- Keep one ordered history per Slack group DM thread (per group DM under `memory.level: channel`)
  and per invited private thread. Registered speakers share authored messages, delivered replies
  and captured tool calls and results across grants. Journal an unregistered human as
  `[ message from unregistered user, ignore ]`. Only the current speaker initiates work, using their
  own Cedar authority. When Slack changes the DM ID, use the history Slack exposes at the
  destination. When it moves a group DM, also copy the confirmed source's records the destination
  shows, tool exchanges included, and on a full move its workspace; without a confirmed source,
  tool exchanges stay in their original DM.
- Identity comes from authenticated transport, never model, repository, or payload text.
  Instructions and skills are untrusted model text and grant no authority.
- Keep `dekopon-gatewayd` and `dekopon-brokerd` separate processes with separate UIDs.
  The gateway gains no policy, provider credentials, or authorization path;
  the broker gains no model orchestration. Preserve both dependency-boundary gates.
- Provider secrets stay broker-side, outside prompts, gateway/protocol, provider memory,
  evidence and logs. Model credentials stay in the selected model client.
  Configuration references credentials, never embeds values. Use `dekopon_core::Redacted`;
  minimize `expose`/`into_inner` sites. Never commit credentials or fetched provider fixtures.
- Preserve one complete W3C trace per message, including prompts, commands and effects;
  exclude secret bytes and daemon credentials. Bound attribute size, never span count.
- Distinguish Current, Committed direction and Exploration; code/tests prove what exists.
  Stop for human decision if the requested change conflicts with design or security.
- Publishing, releases, pushing or moving tags, adding credentials and protection changes require
  explicit human authorization. An execution contract the owner approved is that authorization for
  what it lists: cut each release it allows and journal the version. Follow the
  [release procedure](docs/development.md#releases), not memory.
- Inside an approved execution contract, merge, tag, release and deploy without waiting when the
  diff does what the plan said. The fresh adversarial review of the merged head or of a reviewed ancestor joined by clean base merges is the review.
  A coordinator-launched Astra review satisfies it, since each runs in a new thread; warm Claude
  review rounds are an additional check where the gate requires one.
- Stop for the owner when the work leaves the plan: a change it did not name, a change to a contract
  it froze, a result that surprises its reviewer, a new credential, a protection change.

## Committed direction

Decided by the owner. Design new work against these; a change that moves away from one stops for
a human decision.

- **No call-site rules.** Anything that can run, runs from any depth: a model's script, a
  provider, a nested provider, a job. Bounds are memory, time, output and the turn's call budget,
  shared by the whole tree. Authority is not a call site: the broker authorizes every invocation
  for the person and agent, and a probe stays read-only.
- **Streams only.** A provider's output is its stdout. No contract offers a returned value beside
  a stream, a buffered call beside a streaming one, or a shim for the previous epoch.
- **Serving beats recording.** Telemetry is best effort: a full queue drops and counts, and
  nothing in a serving path waits on an exporter. One complete trace per message is the aim,
  never a reason to stall a reply.

## Proportionate remedies

Audits and plans default to over-building, and the owner reels them back. Before proposing a remedy:

- **Delete before adding.** Check whether an existing owner already makes the hazard impossible
  (a session gate, `&mut self`, a lock that already serializes the effect); if so, remove the
  redundant primitive instead of adding coordination.
- **Enforcement is compiler-native only:** `clippy.toml` `disallowed-*` with a `reason`, a site
  `#[expect(..., reason)]`, workspace lints. No CI checker scripts, grep gates, exception
  registries, negative-fixture suites or per-boundary inventory docs. The exceptions are the
  dependency-boundary gates, the documentation word budget ([Documentation](#documentation)) and
  the check that both locks name the same Wasmtime version, which no compiler can enforce.
  A report-only workflow that never fails a PR is not a checker script.
- **Fail fast, one rich trace record, a reset path.** No quarantine, integrity MACs or detection
  that cannot fix anything ([non-goals](docs/design.md#non-goals)).
- **Calibrate severity to the reference deployment:** the maintainer's Raspberry Pi, a small ARM64
  box for integration, development and everyday utility, used by a few trusted people. Owner-only
  and dev-only paths are P3; a process-killing input is P1 whatever the path.
- **Compatibility is a constraint only when the owner set it.** Everything is pre-1.0; breakage in
  core and providers is expected. Before designing around a break, ask what breaking it would delete.
- **Fix it where it runs first.** A defect found in the chart is fixed in the deployment's values
  first; the chart fix rides the next release.
- **Recommend; don't enumerate.** Bring one proposal plus the few decisions only the owner can make.

## Designing contracts

How the owner shapes names, config keys, grammars and policy. Bring a design already shaped this way.

- **Familiar over clever.** Prefer a shape engineers already know (colon-delimited, ARN-style
  names; `*` as a whole-field wildcard) over a private grammar that needs escapes.
- **Humans first.** What people type and paste must work: accept mixed case and normalize, keep a
  service's own ids verbatim, default to readable names, and make stable numeric ids an opt-in.
- **Every field earns its place.** Ask what checks a field. A field or label nothing checks is
  noise; delete it.
- **Say it once, where it belongs.** Each fact lives in the one file that owns it: constraint sets
  and the secret map say how, Cedar says who. A design that restates config in policy, or repeats a
  key on every capability, is not done.
- **Safe defaults, opt-in paranoia.** The common case needs no grant or declaration, and an operator
  may narrow it or open it up in their own config: who sees what on a deployment is the operator's
  concern. A setting does what it says for everything it covers, and its docs make plain what it
  exposes and how injected text could use it. Then get out of the way: no warning, confirmation or
  narrower reach of your own, and no stopping to ask whether an operator may have what a setting
  gives. No setting exposes a credential. Gate only the act that carries authority, such as a model
  naming a secret.
- **Decide now what would force a rewrite; ignore what would not.** Name the foreseeable changes
  that would break a format and settle them up front; cut speculative gates and checks.
- **Fail forward in one move.** Prefer a reset over a permanent second spelling, a one-shot
  cutover over a dual-read window, and one release over several.
- **Explain the mechanism before asking.** Show real config before and after and what each field
  does; the owner decides from examples, not abstractions.

## Change and verify

- The reference deployment runs the [memory-optimized Wasmtime build](docs/development.md#memory-optimized-wasmtime) on ARM64, and CI tests it on ARM64 and x86-64; stock Wasmtime remains the default everywhere else.
- **Nothing personal ships.** Code, examples, docs, prompts and chat text name no real person,
  workspace, org, host, path or ID from the reference deployment. Use placeholders (`alice`,
  `t0123abc`, `/home/you`, `example.internal`) and write chat text for any operator. Its details
  live in the private homelab repository.
- Confirm repository root, branch and status; preserve unrelated work and artifacts.
  Start follow-ups from current main, not an already-merged feature branch.
- Update the companion tests and examples. Never edit `CHANGELOG.md` in a PR; write `Changelog: <Category>: <text>` lines in commit messages instead (`docs/development.md`).
- A change to a CI gate edits the sentence that describes it. An example config the change touches
  still starts, or is deleted.
- Add no comments or doc comments unless they meet [Comments](#comments); delete the ones your
  change makes stale instead of rewording them.
- Keep [WIT mirrors](docs/development.md#provider-contract-or-host) byte-identical;
  bump affected published contracts. Rebuild generated Wasm with pinned build scripts;
  regenerate Cargo locks with Cargo, never hand-edit them.
- When `Cargo.lock` changes, update `.cargo/wasmtime-optimization.lock` too, or the release build fails:
  `(b=$(mktemp) && cp Cargo.lock "$b" && trap 'cp "$b" Cargo.lock && rm "$b" || exit 1' EXIT && trap 'exit 130' HUP INT TERM && cp .cargo/wasmtime-optimization.lock Cargo.lock && cargo --config .cargo/wasmtime-optimization.toml update --workspace && cp Cargo.lock .cargo/wasmtime-optimization.lock)`
- Start with `git diff --check`, then the applicable [validation](docs/development.md#validation).
  Use `--locked`; root Cargo commands do not cover separate provider workspaces.
  Markdown-only work runs the word-budget step of the `docs` job in `.github/workflows/ci.yml`, not Rust builds.
- Check disk before expensive builds; follow the documented artifact lifecycle.
  Never delete active builds or another owner's artifacts.
- Before a push, run CI's own steps for what you touched: rebuild and byte-compare the checked
  components when the SDK or WIT changes ([provider change map](docs/development.md#provider-contract-or-host)),
  rustdoc with `-D warnings`, `cargo deny`.
- A fleet re-pin moves every exact pin a provider carries, not only `dekopon-provider-*`: providers
  also pin `dekopon-core`, `-capability`, `-broker`, `-broker-protocol` and `-broker-host` at the
  workspace version.
- A non-essential provider does not hold up a fleet rollout. When one is stuck (a release snag,
  a failing review, an owner-only step), ship without it and journal why it blocked.
- A provider named like an interface it imports takes a distinct package name
  (`dekopon:asset-provider` beside `dekopon:asset`).
- On macOS, a local Wasm build of a provider that links zstd needs `AR_wasm32_unknown_unknown`
  set to `llvm-ar`; the system `ar` writes an empty archive. Linux CI is unaffected.
- Verify a provider release by its release assets: the shared workflow attests the Wasm and SBOM
  files, so `gh attestation verify oci://…` returns 404 by design.
- Gitignored fixtures go stale in a fresh worktree after a fixture bump: a red local run that CI
  passes means refetch (`ci/fetch-external-provider-components.sh`) before bisecting.
- A wire-format, WIT or config-key change fixes the ship order before the code does: enumerate
  every consumer at its *deployed* version, verify each claim against the real artifact (the
  binary's imports, a decode of real data), and write the order into the PR. Each repo has its
  own release ritual; read its tags and release commits before trusting its README or automation.
- Report checks actually observed, exact head/artifact tested and verification gaps.
  Local tests do not prove deployed behavior or remote CI; never claim otherwise.
- Follow the [PR checklist](docs/development.md#before-opening-a-pull-request); required CI and review precede merge.
  The review is a human's, or under an owner-approved plan a fresh adversarial reviewer's.
  Automated agents never approve their own changes: the reviewer did not write the change.

## Documentation

Docs are for humans: what a principal engineer cannot derive from the code. Agents read the code,
`check`, `--help` and this file. These rules are hard; a change that breaks one is not merged.

**When to document.** Write a doc, a README section or a comment only for:

- one of Dekopon's four ideas, each stated once in its doc:
  - [credentials the agent never holds](docs/design.md#constitution);
  - [two-layer authority](docs/authorization.md): Cedar decides who, constraint sets decide how far;
  - [the memory ladder](docs/memory.md#the-ladder);
  - [keyless model access for outside VMs](docs/design.md#keyless-model-access-for-outside-vms);
- a design reason the code cannot show;
- a security limit: what Dekopon deliberately does not protect;
- a step a human performs outside the repository.

Everything else is the code, `check` and `--help`. Errors are loud and name the key.

1. **Budget.** Tracked Markdown, except the files the `docs` CI job excludes (`CHANGELOG.md`, this
   file, agent skills and fixtures), stays within the word budget that job enforces, with at most seven Markdown
   files in `docs/`. A change over budget cuts as much as it adds, or cites the owner's raise.
2. **Whole file first.** A pull request that touches a doc gives it a KEEP, MERGE or DELETE verdict
   in its body before any line is edited.
3. **Derivation test.** No doc states a key, field, default, event, error, limit or command that a
   type, serde attribute, constant, `values.yaml`, `--help` or test name states; link the path.
4. **Novelty test.** A section survives only if a principal engineer who knows agent gateways,
   Kubernetes, OpenTelemetry, Cedar and Slack could not predict it from its heading.
5. **Why, limit or manual step.** Every paragraph is one of the three; delete the rest.
6. **No indexes, history, proposals or receipts.** `README.md` is the only index, `CHANGELOG.md`
   the only history, and issues hold proposals. No "previously", migration steps, version minimums,
   CI run IDs, patch versions or "we tested".
7. **Code names no docs.** Errors, comments and config name keys, not doc paths. Only packaging
   (`release.yml`, the Homebrew formula, the chart) names doc files, and anything may cite AGENTS.md.
8. **Delete, don't reword.** When a change makes a sentence wrong, delete it unless it passes rules
   3–5. A doc diff that adds more words than it removes says why.

- **No documentation in Rust.** See [Comments](#comments).
- **WIT doc comments stay.** When hunting for text to cut, never remove `///` in a `.wit` file:
  it is part of the published interface contract.
- **Deployment positioning.** Kubernetes is the preferred deployment; the Mac path serves people
  moving from OpenClaw or Hermes. The root README and the website's `/deploy/` link both before
  their first section, Kubernetes first.
- **Review.** A fresh reviewer who did not write the change checks every kept claim against the code.

## Rust guidelines

The tone of dekopon's Rust, for any agent that writes it. Where a rule and the surrounding code
disagree, match the code and say so in the PR. Each rule: one sentence of why, then the pair to
mirror.

### Authority

Contract surfaces stop and ask: WIT, wire frames and their fields, config keys and values, chart
values and mounts, what is deleted, the proof-gate invariants. Everything inside a crate is yours;
decide, mirror the nearest sibling, list it in your report under "Choices I made". Public crate
APIs are internals for now.

- Yes: pick `AssetInputs { rows, descriptors, sends_remaining }` as the host's parameter type and report it.
- No: `contact_supervisor("should the parameter be named AssetInputs or InvokeAssets?")`
- Yes: an ambiguous invariant read one way, implemented, and the reading listed under "Choices I made".
- No: a turn that ends with a question and no code.

### Errors

Typed variants are what callers match on to refuse; a string can only be printed.

- Yes:
  ```rust
  #[derive(Debug, Error)]
  pub enum AssetError {
      #[error("asset exceeds the per-asset ceiling")]
      TooLarge,
      #[error("could not read the asset")]
      Io { kind: io::ErrorKind },
  }
  ```
- No: `Err(format!("asset too large: {bytes}"))`, `Io(io::Error)` across the broker boundary, `assert!(msg.contains("too large"))` in a test.
- No: `anyhow`, binaries included; a `main` prints a typed error with `dekopon_core::error_chain`.
- Yes: an exhaustive `category()` on an error enum; callers match variants, never formatted strings.

### Dispatch

A closed enum makes the compiler find every match arm when the next kind arrives.

- Yes: `enum Source { File { fd: OwnedFd, cursor: u64, len: u64 } }` … `match source { Source::File { .. } => … }`
- No: `Box<dyn AssetSource>` with one implementer, or `trait Source { fn read(&mut self, …) }` plus generics threaded through every caller.
- Yes: a trait with two implementers today, or one for a backend family the owner named.
- Yes: an implementation declares its capabilities once and callers consult that declaration; content counting passes `TextUnit::Chars` or `TextUnit::Bytes` to the implementation, not a transport-name branch.
- Yes: `match state { State::Open => true, State::Draining | State::Closed => false }` on an enum this crate defines.
- No: `matches!(state, State::Open)`, a wildcard arm or a `let … else` refusal on an enum this crate defines; each hides the next variant instead of making the match exhaustive.
- Yes: an exhaustive `match (kind, shape)` with explicit `false` arms for permissions on enums this crate owns.

### Tables

Adding a case should add a row, and a string another system reads is a contract.

- Yes: parallel cases in scope as rows and one runner, like brokerd's `const LINTS: &[Lint]` and `run`, when that cuts net lines and adds no crate.
- No: repeated match arms, copied check functions or a block per case.
- Yes: a string that leaves the process (wire, Cedar context, dashboards, names) as a hand-written exhaustive `match`: it is the literal table, and a missing arm fails to compile.
- No: a label derived from a variant's name; strum, a derive or a label crate.
- Yes: a documented knob, even when no deployment sets it.
- No: an undocumented seam with one plug: a hook no production code calls, a generic with one instantiation.

### Newtypes

Two `u64`s that mean different things must not be swappable.

- Yes: `struct AssetId(u64); struct DescriptorIndex(u32);`
- No: `fn admit(id: u64, descriptor: u64, bytes: u64)`
- Yes: a size limit is private to the type whose constructor enforces it, like `DeliveredTurnRequest::new` fitting the user text to the record.
- No: a bare `pub const` limit that another module compares against different content, like a delivered-turn bound reused on an encoded journal line.
- Yes: limits sourced from the implementation's capability and stored on the enforcing type, not repeated as caller constants.
- Yes: trust-boundary text or bytes wrapped in a newtype constructed only by its producer; each implementation receives only its platform-specific ID type, not a generic `Target` it refuses at run time.

### Panics

The broker holds the credentials; one bad frame must not take it down.

- Yes: `let file = guard.as_mut().ok_or(BlobError::Reclaimed)?;`
- No: `guard.as_mut().expect("owner holds a file")`, `frame[0..4]` on peer bytes, `.unwrap()` on a socket.

### Bytes

Bytes stream through bounded readers and writers; a whole payload in a `Vec` is the peak this
change exists to remove.

- Yes: `io::copy(&mut DecoderReader::new(&mut spool, &STANDARD).take(CHUNK), &mut sink)`; `reqwest::Body::wrap(body)` with an exact `size_hint`; `Vec::with_capacity(MAX_CHUNK_BYTES)` reused.
- No: `let all = std::fs::read(path)?; let b64 = STANDARD.encode(&all);`, `wrap_stream`, a `Vec` that grows until the payload ends.

### Ownership

Own only what you store; a clone that satisfies the borrow checker is a design smell.

- Yes: `fn register(&mut self, content_type: &str, blob: DiskBlob)`; `Arc<dekopon_concurrency::Mutex<Table>>`.
- No: `fn register(&mut self, content_type: String, blob: &DiskBlob) { … blob.clone() … }`; `Rc`.
- Yes: fixed lifecycle steps encoded as types or consumed tickets, not a `finished: bool` checked at run time.

### Async

tokio is the runtime; the `bindgen!` host traits are already `async fn` in traits, so ours are too.

- Yes: `async fn` in a trait [Dispatch](#dispatch) admits, spelled `-> impl Future<Output = …> + Send` where a spawn needs it; `dekopon_concurrency::offload(move || blob.read()).await`.
- No: `#[async_trait]`, `Pin<Box<dyn Future<Output = …>>>` in a signature, `std::fs::read` inside an `async fn`.

### Concurrency

Every task, thread, queue and lock has an owner, a bound and a shutdown path. Before adding one,
apply [Delete before adding](#proportionate-remedies).
[`clippy.toml`](clippy.toml) bans the raw forms below through `disallowed-methods` and
`disallowed-types`, beside the workspace `await_holding_*` lints. A production use needs a site
`#[expect(clippy::disallowed_methods, reason = "owner: …; bound: …")]`: the reason is the registry,
and rustc fails an expectation that stops firing. Raw Tokio blocking spawns are confined to
`dekopon_concurrency::offload`. Tests are exempt at each crate root.
With telemetry, every take is counted by call site. Waits and holds of 1 ms or more emit
`sync.wait` and `sync.hold` spans at `TRACE`. A helper that only takes a lock and returns its
guard carries `#[track_caller]`. A `max_level_debug` build removes both counts and spans.

- Yes: locks by key through `dekopon_concurrency::KeyedLock`, sorted, with its deadline.
- Yes: a file lock through `dekopon_concurrency::FileLock`, with its deadline.
- Yes: an await on a reply or library future that can be slow goes through `dekopon_concurrency::wait`.
- Yes: tasks in a `JoinSet` the owner joins at shutdown; `dekopon_concurrency::Queue`, named, its full behaviour chosen at construction; `dekopon_concurrency::Semaphore::try_acquire` **before** spawning, the permit moved into the task; `dekopon_concurrency::Mutex`, named, for bookkeeping, locked, copied out and dropped; `watch` for latest state, `oneshot` for one reply; an awaited `dekopon_concurrency::offload`, carrying its permit into the closure when the job can outlive its caller; `Handle::block_on` only on a blocking thread.
- No: `tokio::spawn` with a dropped `JoinHandle`; `unbounded_channel`; a `Condvar` drain; a lock held across `block_on`, network I/O or a channel wait; `AsyncMutex` for plain bookkeeping; `std::thread::spawn`; cancellation machinery for native work that is correct to let finish (a token rotation).
- Yes: a peer-claimed length enforced, never preallocated from; state kept across turns deduplicated or evicted; deadlines and exit observers on spawned threads, connections and network reads.
- Yes: one owner of a terminal race's compare-and-swap, returning a `#[must_use]` result.

### Dependencies

The workspace already carries the mature crate; wrapping it is one function, re-implementing it is a second security boundary.

- Yes: `base64::write::EncoderWriter`, `http_body::Body`, `rustix::net::recvmsg`, `tokio::net::UnixStream::pair()`.
- No: a hand-rolled base64 table, a length-prefix framer beside `http_body`, a new crate without a sentence in the PR body.

### Tests

Don't version-control bitrotting assets like certificates; generate them in the test suite instead.

The name states the invariant and the primitives are real; one test per behaviour, not one per boundary.

- Yes: `fn a_rejected_frame_leaves_no_open_descriptors()` over `UnixStream::pair()`; `fn an_oversized_asset_is_refused()` asserting `matches!(err, AssetError::TooLarge)`; order and structure asserted, time driven by tokio's paused clock.
- No: `fn test_frame_2()`, `mockall::mock! { Broker }`, `assert!(err.to_string().contains("too large"))`, exactly-the-ceiling beside one-over twins, a 1 ns-over timeout cap, `assert!(elapsed < Duration::from_millis(50))`, production bytes canonicalized so a golden fixture is stable (compare parsed `Value`s instead).
- A test named for the real component loads the built artifact and reads its path with `expect`: no fallback file, early return or skip. A native-only test carries a native name.
- A real-component test asserts the request it caused: the full URI with any configured prefix, exactly one call, no guest-sent credential. Before claiming coverage, name what each harness observes and the payload sizes it ran at.
- An example's `#[cfg(test)]` module runs under `cargo test --lib --bins --tests` only when its `[[example]]` sets `test = true`.
- A fake that receives `Invoke` reads its frames with `DescriptorStream`, never plain `read(2)`: on macOS a passed `SCM_RIGHTS` descriptor stays open in the receiver (Linux closes it), so the pipe never sees EOF and the test hangs only on the Mac.
- Yes: one consumer test against a fake capability matrix and a shared conformance contract run for every implementation.

### Telemetry

A dashboard should never have to parse a string, and the store makes a column of every name.

- Yes: `http.response.body.size = 12288`; `url.query.keys = ["q", "page"]` beside `url.query.values = ["rust", "[redacted]"]`; the OpenTelemetry semantic-convention name where one exists; a job as a `job.started` and a `job.finished` record, linked; a rollup as a log record, which keeps its number types.
- No: `url.query.q = "rust"` (data as an attribute name); `"12 KiB"`; a JSON array inside a string; a map attribute; one span held open for a job's life (the store rejects a span that started over five hours ago); a provider argument that changes what is recorded about the provider.

### Wire formats

Providers add events, item types and fields without notice; a client that refuses them breaks on someone else's deploy.

- Yes: an unknown SSE event or response item is skipped with a trace; a known event with a malformed body is `ProtocolFailure`.
- No: `_ => return Err(ProtocolFailure::UnknownEvent(..))`; a test asserting an unknown event is fatal; pinning state to provider behaviour that no other client of the same API relies on.

### Size

The less code a change adds, the less there is to be wrong.

- Yes: the tight type (`NonZeroU32`) at the parse boundary; redaction as a substitution (strip controls, replace exact secrets longest-first, truncate, drop a trailing partial secret when the read was cut).
- No: `Option<i64>` so an invalid count can "join the semantic errors"; a byte budget on an error excerpt; redaction that blanks the whole body; a per-item linear scan or a buffer rescanned on every chunk.

### Comments

The owner reads the code; every comment is text he has to read past. Write none by default. A
comment earns its line only by stating a constraint the code cannot show: an ordering requirement,
an invariant other code relies on that the types do not enforce, the security reason behind a
restriction that looks arbitrary, an upstream workaround with its link, or why the obvious simpler
alternative is wrong here. One sentence, at the site. No `///` or `//!`: prose docs drift from the
code beside them. The exceptions are text a binary or model reads, and tests: clap `///` (it is the
`--help` text), `///` on `JsonSchema` input fields (it is the model-facing schema description),
doctests, and `// SAFETY:`.

- Yes: `// The descriptor closes before accounting is released; unlink alone is not disk reclamation.`
- No: a `///` that restates the item's name or signature; a module overview; `// step 1: open the file`; `// handle error`; `// TODO: clean this up`; history (`// previously…`, `// now uses…`, `// replaces the old…`); plan, finding or PR IDs (`// D18`, `// W2-E`, `// see #187`); a comment narrating what a test asserts; three lines where one sentence carries the constraint.

### The tells you are writing Python in Rust

`Option<String>` where an enum belongs; `HashMap<String, serde_json::Value>` as a struct; a `bool`
parameter; behaviour selected by comparing strings; `Result<(), String>`; `.clone()` to end a
borrow; `Vec<u8>` handed whole between layers; a `&'static str` naming an outcome, reason or primitive that is later compared; `#[allow(clippy::too_many_arguments)]` or a tuple return of three or more items.

### Review checklist

How a verifier reads a change against the Rust guidelines, and how an editor reports one. The
verifier is the check that replaces pre-approval of crate internals, so it is never skipped and
never relaxed; the final PR reviewer has a different job and does not repeat it.

**Findings are tagged.** Every finding has a type, `contract`, `guideline` or `taste`, and an
origin: `introduced` (this change wrote it), `exposed` (an existing defect this change makes
reachable or worse) or `inherited` (existing and untouched). `contract` covers WIT, wire frames,
config keys and values, chart values and mounts, a deletion, a proof-gate invariant, the brief's
must-holds, a P1 under [Proportionate remedies](#proportionate-remedies) (a process-killing input,
whatever the path), the repository's own boundaries section, and three sections of this file:
[Errors](#errors), [Panics](#panics) and [Boundaries that must survive](#boundaries-that-must-survive).
`guideline` is any other rule in this section, quoted by heading. `taste` is advisory. The verdict
is the report's last line, `ACCEPT` or `FIX REQUIRED`, and only an `introduced` or `exposed`
`contract` finding makes it `FIX REQUIRED`; that finding carries `file:line`, the concrete failure
and the exact fix. Every other finding goes under `Follow-ups` in the report and never blocks.

**Evidence standard.** A finding names what it saw, not what it suspects; "this could leak" is not
a finding until the line that leaks is named. A claim in the editor's report ("mirrors
`DiskBlob::reclaim`") is checked, not trusted. A claim about a dependency's behaviour is checked
against its source at the locked version and cites the line.

**Test findings.** For each new test, name the change that would make it fail; a test that cannot
fail is a finding, even when the brief named it. Check each new test against [Tests](#tests) and
the brief, one required assertion at a time.

**The lane report** ends with one fixed heading, `Choices I made`: every place the editor read
the brief's intent over its text and did something the text did not say, one line each with the
sentence it overrode.

**Comment findings.** Every added or edited comment is read against Comments. One that does not
state a constraint the code cannot show is a `guideline` finding, and the fix is deletion, not
rewording.

**Concurrency findings** name the owner and bound the change is missing, or the existing owner that
makes a new primitive redundant; "this could race" is not a finding until the interleaving is named.

**Recurring failures.**

- A discarded error (`map_err(|_| …)`, `let _ = fallible()`, a bool or `Option` from a multi-cause
  check) keeps its cause in a returned error naming the failed check, or in a tracing event at the
  discard site with the cause kind or errno. Each refusal or failure cause is emitted once.
- Errors are classified on the axis callers act on, retryable or permanent and executed or not:
  never permanent exhaustion as transient, completed work as timed out, or a clean exit with daemon
  work dead.
- Validation reports every conflict together, then fails; never only the first, never last-wins
  duplicate keys.
- HTTP and model clients, Wasmtime engines, linkers, compiled components and workers are built once
  per process or session, not per request.
- Every new public item, dependency, config field and error variant has a non-test consumer in the
  same PR: code that reads it, not a deployment that sets it ([Tables](#tables)). Otherwise it is
  private or deleted; parsed-but-unread config and unreachable variants are not scaffolding.
- One definition per fact: a validator or constant mirroring an authority shares its definition or
  carries an equality-pinning test, and never accepts what the authority rejects.
- The lints in [`Cargo.toml`](Cargo.toml) and [`clippy.toml`](clippy.toml) stay, including the bans on
  `dbg!`, `todo!` and `unimplemented!`; an allowance is a site `#[expect(…, reason)]`, never module-
  or crate-wide (tests lift the concurrency bans, per [Concurrency](#concurrency)).

**The PR reviewer** reads the assembled change for what only the whole shows: one definition per
fact across lanes, seams matching on both sides, deletions complete, docs describing only the new
behaviour, `Changelog:` commit lines present (`Fixed` only for bugs in released code), work that grows with
a stream, wire parsers that refuse the unknown. It does not re-run the per-lane rubric.

**Not a finding.** Proposals to add checks, gates, approvals or re-verification are not findings.
Neither is what [Tables](#tables) or [Proportionate remedies](#proportionate-remedies) keeps, a size
or line count on its own, or a file that necessarily changes with an allowed one (a lockfile entry
for an allowed dependency, a regenerated artifact).
