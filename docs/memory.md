# Memory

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

Hot records replay as originals. Older records descend through summaries to metadata.
Summary and metadata rungs are text in one leading `[gateway: earlier conversation]` message, never
executable tool calls.

Older records start at their pin, decider choice, fullest summary or original, in that order.
Only repacks, leaving the hot window and pin changes move them.

A repack starts with the newest `maxTurns` records. If they exceed their shared byte budget,
the gateway steps down attachments, then older records, aiming to leave a quarter free.
Hot records can use the full budget. The gateway drops them oldest first until they fit.
If the newest record alone is too large, it trims tool results before dropping that record.

To preserve cached prefixes, older records stay byte-identical between repacks. Late summaries
wait. The route's memory notice stays fixed before history. Native OpenRouter replay of a turn
recorded as sent keeps its memory notes just before its message.

Some models reject thinking after a context change. Dekopon's OpenRouter client returns each
block only to the same model, and only if its saved digest matches the tools, preceding messages
and earlier thinking, including blocks in the same reply. It ignores cache markers, treats a
string and a single text part alike and skips blocks without digests.

With OpenRouter's `cache.style: automatic` (the default except for `anthropic/` models, which
use `explicitPrefix` by default), the next turn's first request can start with the last request
byte for byte, including instructions and tool steps. This requires unchanged model, tools,
leading system messages and cache key, and a turn recorded as sent. Steers, job notices, natively
shown fetched files, repacks, rung changes, cuts, [withholding](#reading-back-and-pinning),
omissions or retries without reasoning break that guarantee. In shared Slack history, removing
forwarded text or file lists drops the turn's reasoning. Unsent drafts break replay at their step.

`explicitPrefix` moves cache markers as history grows, changing earlier bytes. Other backends
replay messages without that guarantee and omit instructions. The cache key helps routing and
lets the provider link turns. It offers no isolation. Everyone in a Slack room thread shares it.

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

[Tool output](../crates/dekopon-gatewayd/README.md#tool-output) windows and receipts replay, never
the hidden bytes. Text attachments use the stored asset. Workspace readers share spooled files.
Capture can drop the receipt. Removing the last stored marker releases the file. Trimming replay
leaves it alone. Pool limits can evict it sooner. Sweeps spare live turns.

## Memory never grants authority

History, summaries, descriptions and pins never reach the broker as policy input; each later
capability call is a fresh proposal authorized for the person asking now.
