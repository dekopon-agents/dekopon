# Inspirations

Four ideas from Haskell and GHC help explain Dekopon's design. They are analogies for readers who
know Haskell, not claims of influence or equivalence, and each one stops somewhere.

- **Reader and IO.** A model's script is a sequence of effects that runs under an environment it is
  given, like `ReaderT Env IO a`. It isn't a monad, and the environment is no boundary: authority
  lives in the broker, which authorizes every command afresh.
- **Partial application.** A summary job has its model, part sizes and input cap bound by the route,
  and takes the journal record as its last argument. Binding arguments caches nothing. The prompt
  cache is the model vendor's: Dekopon keeps the prefix the same and promises no lifetime.
- **Sparks.** GHC sparks mark pure work that may run before its result is needed, and Dekopon
  likewise writes summaries before a prompt needs them. But a spark is free to drop, and a summary
  is a paid model call that may come out differently each time. So no turn waits for one, a failed
  part stays failed, and the calls are metered but never held against the agent's token budget.
- **Thunks and futures.** A thunk is work held back until it's needed; a future is work already
  running, with a handle. A summary nobody asked for yet is like a thunk. A shell job is like a
  future: it has an id, a way to cancel it and a way to wait. Neither shares its result by itself.
  Running a closure again does the work again, so a stored summary is read, not recomputed.

In one line: compose effects, prepare work before it is needed and share the result, with the
broker, not the script, holding authority.
