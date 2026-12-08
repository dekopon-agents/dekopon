# Inspirations

Four Haskell and GHC ideas help explain Dekopon's design. They are analogies for readers who know
Haskell, not claims of historical influence, formal equivalence or a Haskell runtime. Each entry
says where the analogy stops.

## Reader and IO: a script under an environment

A model's bash script is a sequence of effects that runs under an environment it is given, like
`ReaderT Env IO a` ([IO](https://www.haskell.org/tutorial/io.html),
[ReaderT](https://hackage-content.haskell.org/package/transformers-0.6.1.0/docs/Control-Monad-Trans-Reader.html)).
A script is not a monad, and the environment it receives is not a boundary: the script holds no
credential. Authority lives in the broker, Cedar policy and the Wasm sandbox, and each provider
invocation is a proposal the broker authorizes afresh ([authority flow](design.md#authority-flow)).

## Partial application: a summarizer with its arguments bound

The closest analogy. A summary job fixes its model, part sizes and input cap in the route's
`summaries` block (`SummaryParts` in [`config/memory.rs`](../crates/dekopon-gatewayd/src/config/memory.rs)),
and the journal record is the one argument left
([partial application](https://www.haskell.org/tutorial/functions.html)).
Binding arguments evaluates nothing and caches nothing. Prompt caching is a separate provider
feature that reuses an identical prefix while the provider keeps it, so Dekopon keeps records outside the
hot window with unchanged pins byte-identical between repacks and promises no cache lifetime ([memory](memory.md#the-ladder)).

## Sparks: summaries written before demand

GHC sparks mark pure work that may run in parallel before its result is needed
([concurrency](https://downloads.haskell.org/ghc/latest/docs/users_guide/exts/concurrent.html)).
Dekopon's background engine likewise writes summaries before any prompt needs them
([memory](memory.md#the-journal-and-its-summaries)). A spark is free to drop; a summary call is a
paid, nondeterministic model request. So no turn waits on one, a failed part stays failed, and calls
are metered but never admitted against the agent's token budget.

## Thunks and futures: deferred and running work

A thunk is work held back until demanded; a future is work already running, with a handle for its
outcome ([`async`](https://hackage-content.haskell.org/package/async-2.2.6/docs/Control-Concurrent-Async.html)).
A summary that has not been requested is thunk-like. A running summary is future-like only loosely:
the engine queues its tasks (`SummaryEngine`) and finishing a summary does not change the rung a record already replays at: a summary enters
replay when the record leaves the hot window, its pin changes or a repack runs. The gateway's shell jobs fit the future shape better: each has an id, a cancel
handle and a wait ([`jobs.rs`](../crates/dekopon-gatewayd/src/jobs.rs)). Sharing a result is its own
mechanism. Rerunning a closure or an IO action runs it again, so a stored summary is read, not
recomputed.

## In one line

Compose effects, prepare work before it is needed, share the result: with the broker, not the
script, holding authority.
