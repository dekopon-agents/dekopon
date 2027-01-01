# Rust guidelines

These rules set the style for any agent that writes Dekopon's Rust. They are the detail behind
[Rust guidelines in AGENTS.md](../AGENTS.md#rust-guidelines), which has the rules that hold in every
Rust change and says when to open each section here.

General Rust rules belong in xrl/agents'
[RUST_STYLE.md](https://github.com/xrl/agents/blob/main/RUST_STYLE.md): open the pull request there.
Don't edit the copies here. Keep the lints in [`Cargo.toml`](../Cargo.toml) and
[`clippy.toml`](../clippy.toml). Use a site `#[expect(…, reason)]` for an exception.

## Errors

Typed variants are what callers match on to refuse; a string can only be printed.

- No `anyhow`, binaries included; a `main` prints a typed error with `dekopon_core::error_chain`.
- No `io::Error` across the broker boundary: carry its `ErrorKind`.
- An error enum has an exhaustive `category()`. Tests and callers match variants, never text.

## Dispatch

A closed enum makes the compiler find every match arm when the next kind arrives.

- Write `enum Source { File { … } }` and match it. A trait needs two implementers today, or a
  backend family the owner named.
- No wildcard arm, `matches!` or `let … else` refusal on an enum this workspace defines; each hides
  the next variant.
- An implementation declares its capabilities once and callers consult that declaration, not a
  branch on the transport's name.

## Tables

Adding a case should add a row, and a string another system reads is a contract.

- Parallel cases become rows and one runner, like brokerd's `const LINTS: &[Lint]`, when that cuts
  net lines and adds no crate.
- A string that leaves the process (wire, Cedar context, dashboards, names) is a hand-written
  exhaustive `match`. Never derive one from a variant's name.
- A documented knob stays, even when no deployment sets it. An undocumented seam with one plug goes:
  a hook no production code calls, a generic with one instantiation.

## Newtypes

Two `u64`s that mean different things must not be swappable: `struct AssetId(u64)`. Text or bytes
that crossed a trust boundary get a newtype only their producer can construct. A size limit is
private to the type whose constructor enforces it, and comes from the implementation's declared
capability, not from a constant that each caller repeats.

## Panics

The broker holds the credentials, so one bad frame must not crash it. No indexing into peer bytes,
and no `expect` on something a peer or a disk can change.

## Bytes

Bytes stream through bounded readers and writers. A whole payload in a `Vec` is the peak that
streaming removed, so never `read` a file to encode it, and don't use `wrap_stream`:
give `reqwest::Body::wrap` a body with an exact `size_hint`.

## Ownership

Own only what you store; a clone that satisfies the borrow checker is a design smell. Encode fixed
lifecycle steps as types or consumed tickets, not a `finished: bool` checked at run time. Use `Arc`
for shared ownership across tasks.

## Async

Use Tokio and write `async fn` in traits, or `-> impl Future<Output = …> + Send` where a spawn
needs it. No `#[async_trait]` or boxed futures in a signature. Await blocking work through
`dekopon_concurrency::offload`.

## Concurrency

Every task, thread, queue and lock has an owner, a bound and a shutdown path. Before adding one,
apply [Delete before adding](../AGENTS.md#proportionate-remedies). A site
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

## Dependencies

The workspace already carries the mature crate; wrapping it is one function, re-implementing it is a
second security boundary. A new crate needs a sentence in the PR body.

## Tests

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

## Telemetry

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

## Wire formats

Providers add events, item types and fields without notice; a client that refuses them breaks on
someone else's deploy.

- An unknown SSE event or response item is skipped with a trace; a known event with a malformed body
  is `ProtocolFailure`.
- Don't pin state to a behaviour that no other client of the same API relies on or test that
  unknown events are fatal.

## Size

The less code a change adds, the less there is to be wrong. Parse into the tight type (`NonZeroU32`)
at the boundary. Redact by substitution (strip controls, replace exact secrets longest-first,
truncate, drop a trailing partial secret when the read was cut), never by blanking the whole body.
Avoid byte budgets on error excerpts, linear scans per item and rescanning a buffer on each chunk.
