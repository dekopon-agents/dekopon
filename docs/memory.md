# Memory

An agent remembers a conversation by replaying its transcript into the next prompt. Summaries are
written before they are needed, and the replayed history changes as rarely as possible, so the
provider's prompt cache keeps matching. The keys are in
[`config/memory.rs`](../crates/dekopon-gatewayd/src/config/memory.rs) and the route's `memory:`
block in [`config.rs`](../crates/dekopon-gatewayd/src/config.rs).

## The journal and its summaries

On a route that recalls from `sessions.journal`, the gateway appends one record per turn after the
reply: the message as the model received it, with its gateway notices, time sample, memory notes and
reply-mode instruction, then the answer, reasoning, and every tool call with its result. A message
that lists the conversation's files keeps the person's text and arrival markers instead. A Slack
room record keeps authored text, delivered replies, tool calls with their results and gateway
notices about the room's own turns, never reasoning or undelivered text; it keeps the message as
sent only when the message carries no forwarded text and no file list. Records are plaintext files
under the gateway's UID, with no encryption at rest, evicted whole by age and per-agent size.

A background engine then writes each record's summary parts through the route's model or
`summaries.model`. Each part adds detail to those before it, so `summary-1` is a gist and the last
part the fullest. No reply or turn waits on them, and a failed part stays failed, never faked.
Summary calls are metered but never admitted against the agent's token budget, which does not cap
them.

## The ladder

The newest records, the hot window, replay as originals, tool results cut to fit. An older record
replays at one rung: the original, then each summary from fullest to shortest, then a metadata line
(number, time, size, and each tool call's outcome). Summary and metadata rungs are text in one
leading `[gateway: earlier conversation]` message, never executable tool calls.

An older record starts at its pin, else the decider's choice, else its fullest summary, else the
original. It changes rung only when:

- a repack runs;
- it leaves the hot window;
- the model changes its pin.

A repack runs when the history outgrows the route's byte or turn bounds. It keeps the newest
`maxTurns` records and steps down attachments, then older records one rung at a time, then hot
records whole, until the history fits three quarters of `maxBytes`. A record with no rung left is
omitted and the model is told which, never silently lost.

**Why the cache stays warm.** Providers cache exact prefixes. A history trimmed from the front, or
summarized afresh each turn, changes the prompt's first bytes. Between repacks, everything older
than the hot edge is byte-identical from one request to the next, and a summary that finishes late
waits for the next repack rather than rewriting a record in place. A repack changes those bytes, and
with a hot window of four or more turns the quarter of headroom means one never follows another. The
memory notice before the history describes the route's replay and is the same on every turn. Notes
about a turn's own memory sit just before its message and replay with that turn when it was recorded
as sent and replays natively on OpenRouter; in a Slack room any later participant can receive them,
whatever their grant.

On an OpenRouter model whose `cache.style` is `automatic` (the default, except that `anthropic/`
models default to `explicitPrefix`), a turn whose record reached the journal, with no steer, job
notice, file list or natively shown fetched file, replays its instruction, message and each tool
step as sent. The next turn's first request then begins with that turn's last request, byte for
byte, while the model, tools, leading system messages and cache key stay the same, no repack, rung
step or omission falls between the two turns, nothing in the earlier turn's record was cut to fit,
and that last request was not a retry without reasoning. A Slack room keeps no reasoning, so a room
turn with a tool step, or with forwarded text, replays in another shape and breaks that match.
`explicitPrefix` moves its cache marker as history grows, which changes an earlier message's bytes,
so it has no byte guarantee. Other backends replay the message with no byte guarantee and never
replay the instruction. The per-conversation cache key is a routing hint, never isolation, and it
lets the model provider link a conversation's turns. Every participant's room turns in a Slack room
thread send one key, the room's for that thread.

## Reading back and pinning

`read_memory_record` returns any rung of a retained record, the original included, in bounded byte
ranges. `set_memory_pin` fixes the rung a record or attachment replays at; `clear_memory_pin`
removes it. A pin survives restarts but forces nothing: a repack can still step a pinned record
down. Reads are refused once a record has expired or its grant changed.

## The decider

`selection: {decider: …}` adds a second opinion to the ladder. At most once per turn, the gateway
asks a broker capability where the oldest undecided older record should start. It sees metadata only
(whether bash ran, outcome, exit status, age, size, pin), never text, and may choose only that
record's summaries or metadata. The broker authorizes the call like any other. The choice applies at
the next repack; a refusal or invalid answer leaves the ladder in charge.

## Attachment summaries

`summaries.attachments` turns on images, documents or both: the gateway describes
each attached file it still holds, after the reply, through the summary model, and downloads nothing
for it. The attachment then replays as its description. Pinned to `native`, an image or binary
document replays as the file itself when the replying model accepts it; text documents have no
native rung and open with `fetch_chat_asset`.

The file reaches the summary model without the replying model asking. The description is untrusted
text that replays to everyone the history replays to, never carries the file's name or platform
locator, and is evicted with its record.

## Who the history replays to

A direct message's history is its sender's. Everyone in a group DM, channel or thread shares that
conversation's one history, so one participant's earlier prompt and answer replay to all of them; a
person who wants a private history DMs the agent. It is never cross-agent or cross-conversation
memory.

`level` decides how a journal-recall Slack group DM splits that history. `thread`, the default,
keeps one history per thread; a top-level post starts its own. `channel` shares one recall window
across the group DM's threads, so one thread's turn can shift what every other thread's next request
recalls and make that prefix ineligible for the provider's prompt cache. Other threads already keep
one history each, and a `kind: [directMessage]` route refuses `level: channel` at load.

## Durable memory

For memory that outlives retention, the broker can host a storage provider on the three
chat-memory routes. When Cedar grants all three to the sender, the gateway records each turn after
the chat service accepted the answer, and the model may retrieve but never record turns. Stored
turns never enter a prompt on their own. Recording does not deduplicate, and there is no deletion,
export or encryption at rest.

`continuityPolicy: paranoid` starts a new durable-memory generation when the sender's effective
authority changes, even between turns whose GitHub facts or trigger a policy reads, though message
and probe turns share one; `relaxed` never does.

| `paranoid` [rotates](../crates/dekopon-broker/src/continuity.rs) on | Neither rotates on |
|---|---|
| capabilities, providers, storage access, HTTP authority, CA bytes | limits, timeouts, artifact digests, binding names, map revision |
| applicable request policy, secret references, sinks | inapplicable policy, labels |

## Memory never grants authority

History, summaries, descriptions and pins never reach the broker as policy input; each later
capability call is a fresh proposal authorized for the person asking now.
