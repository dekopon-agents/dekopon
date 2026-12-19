# Memory

An agent remembers a conversation by replaying its transcript into the next prompt. The gateway
keeps replayed history stable so the provider's prompt cache keeps matching.

## The journal and its summaries

With storage configured, the gateway appends one record per persistent turn after replying.
It keeps the message as received by the model, answer, reasoning, tool calls and results.
Outside direct messages, messages listing conversation files retain only text and arrival markers.
Slack room records keep authored text, delivered replies, tool exchanges and room notices.
They exclude unsent drafts and keep messages as sent only without forwarded text.
Records are unencrypted files under the gateway's UID, removed whole by age, per-agent size or
[forgetting](#reading-back-and-pinning).

`summaries: {}` on the route or agent enables background summaries.
The gateway writes each record's summary parts through the route's model or `summaries.model`.
Neither replies nor turns wait. Failed parts stay failed, never faked.
Summary calls are metered outside the agent's token budget.

## The ladder

The newest records, the hot window, replay as originals. An older record replays at one rung.
The ladder descends from the original through summaries of decreasing detail to a metadata line.
Summary and metadata rungs are text in one leading `[gateway: earlier conversation]` message, never
executable tool calls.

An older record starts at its pin, else the decider's choice, else its fullest summary, else the
original. It changes rung only when:

- a repack runs;
- it leaves the hot window;
- the model changes its pin.

A repack starts with the newest `maxTurns` records. If they exceed their shared byte budget,
the gateway steps down attachments, then older records, aiming to leave a quarter free.
Hot records can use the full budget. The gateway drops them oldest first until they fit.
If the newest record alone is too large, it trims tool results before dropping that record.

**Why the cache stays warm.** Providers cache exact prefixes. A history trimmed from the front, or
summarized afresh each turn, changes the prompt's first bytes. Between repacks, everything older
than the hot edge is byte-identical from one request to the next, and a summary that finishes late
waits for the next repack. The memory notice before the history describes the route's replay and
is the same on every turn. Notes about a turn's own memory sit just before its message and replay
with that turn when it was recorded as sent and replays natively on OpenRouter.

On an OpenRouter model whose `cache.style` is `automatic` (the default, except that `anthropic/`
models default to `explicitPrefix`), a turn whose record reached the journal as sent, with no
steer, job notice or natively shown fetched file, replays its instruction, message and each tool
step as sent. The next turn's first request then begins with that turn's last request, byte for
byte, while the model, tools, leading system messages and cache key stay the same, no repack, rung
step or omission falls between the two turns, nothing in the earlier turn's record was cut to fit
or [withheld](#reading-back-and-pinning), and that last request was not a retry without reasoning.
In shared Slack history, removing forwarded text or a file list drops the turn's reasoning. An
unsent draft breaks the match at its step.
`explicitPrefix` moves its cache marker as history grows, which changes an earlier message's bytes,
so it has no byte guarantee. Other backends replay the message with no byte guarantee and never
replay the instruction. The per-conversation cache key is a routing hint, never isolation, and it
lets the model provider link a conversation's turns. Every participant's room turns in a Slack room
thread send one key.

## Reading back and pinning

The model can read any rung of a retained record and pin the rung a record or attachment replays
at. A pin survives restarts but forces nothing: a repack can still step a pinned record down. Reads
enforce expiry and the same [audience](#who-the-history-replays-to) as replay.

`forgetting: on` in a route's `memory` block lets the model remove records it judges about a topic,
with summaries and pins, for every thread sharing the journal. Records withhold search results, and
reads from a turn that forgets. Slack, the trace, durable memory and replies quoting a record keep
copies. Anyone the route answers, or injected text, can trigger it.

## The decider

`selection: {decider: …}` adds a second opinion to the ladder. At most once per turn, the gateway
asks a broker capability where the oldest undecided older record should start. It sees metadata
only, never text, and may choose only that record's summaries or metadata. The choice applies at the
next repack; a refusal or invalid answer leaves the ladder in charge.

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

`chatMemory.continuityPolicy` governs every agent's journal replay and record reads.
Direct messages belong to their sender. Ordinary channels share history.
Both require matching grants under `paranoid`.

With `relaxed`, you keep your conversation as tools change. Shared threads replay other
people's tool results even to participants with fewer tools. Text a tool fetched can
steer the model on another person's later turn.

With storage, registered participants in a Slack group DM or invited or followed private
thread share retained turns, including tool results and record reads, across grant changes.
Tool-step reasoning replays only with matching grants. Private threads stay separate. Group DMs
share by thread unless `memory.level: channel` pools them. Only the current file list identifies
usable files.

## Durable memory

For memory that outlives retention, the broker hosts a storage provider on three chat-memory
routes. When Cedar grants all three to the sender, the gateway records each turn the chat service
accepted; the model never records. Stored turns never enter a prompt on their own. Recording does
not deduplicate; nothing is exported or encrypted at rest. A fourth route, granted separately,
deletes given turns from the sender's durable memory.

[`paranoid`](#who-the-history-replays-to) rotates the durable generation when effective
authority changes, including GitHub facts or triggers a policy reads. Message and probe
turns share one. `relaxed` never rotates.

| `paranoid` [rotates](../crates/dekopon-broker/src/continuity.rs) on | Neither rotates on |
|---|---|
| capabilities, providers, storage access, HTTP authority, CA bytes | limits, timeouts, artifact digests, binding names, map revision |
| applicable request policy, secret references, sinks | inapplicable policy, labels |

## Big script results

Receipts count all bytes and lines, identify the whole output or saved prefix in `spool/ID`,
or explain why nothing was kept. Readers of the agent's shared conversation workspace can read it.

Trimming replay preserves the file. Dropping the last stored receipt deletes it. Pool limits
can evict it sooner. Sweeps delete orphans after `sessions.memory.retention.spoolSweepAfterMs`
from last modification. Live turns protect pending files.

## Memory never grants authority

History, summaries, descriptions and pins never reach the broker as policy input; each later
capability call is a fresh proposal authorized for the person asking now.
