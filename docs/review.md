# Review checklist

How a verifier reads a change against these guidelines. The verifier replaces pre-approval of crate
internals, so never skip or relax it.

**Findings are tagged** with a type and an origin. The type is `contract` (what
[Authority](../AGENTS.md#authority) says stops and asks, a must-hold of the brief, a P1, [Errors](rust.md#errors),
[Panics](rust.md#panics) and [Boundaries that must survive](../AGENTS.md#boundaries-that-must-survive)), `guideline`
(any other rule here, quoted by heading) or `taste`. The origin is `introduced` by this change,
`exposed` (it makes an old defect reachable or worse) or `inherited`. Only an `introduced` or
`exposed` `contract` finding makes the report's last line `FIX REQUIRED` instead of `ACCEPT`, and it
carries `file:line`, the concrete failure and the exact fix. The rest go under `Follow-ups` and
never block.

**Evidence.** A finding names what it saw, not what it suspects: the line that leaks, the
interleaving that races, the missing owner or bound. A claim in the editor's report is checked, and
one about a dependency cites the line in its source at the locked version. Name the existing owner
if it makes a new primitive redundant. Check each new test against [Tests](rust.md#tests) and each
assertion the brief requires. Name the change that would make it fail. A test that cannot fail
is a finding. Read every changed comment against [Documentation](../AGENTS.md#documentation) and flag a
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
  same PR, tests aside ([Tables](rust.md#tables)).
- A validator or constant that mirrors an authority shares its definition or has a test that pins
  them equal, and never accepts what the authority rejects.

**The PR reviewer** checks the assembled change without repeating the per-lane review. Look for
duplicated facts across lanes, mismatched interfaces, incomplete deletions, stale docs, missing
`Changelog:` lines, work that grows with a stream and wire parsers that refuse unknown input
from other services.

**Not a finding:** a proposal to add checks, gates, approvals or re-verification, what
[Tables](rust.md#tables) or [Proportionate remedies](../AGENTS.md#proportionate-remedies) keeps, size or line count
alone, or a file that necessarily changes with an allowed one.
