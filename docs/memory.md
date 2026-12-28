# Memory

## The journal and its summaries

With storage configured, the gateway journals persistent turns after replying.
Outside Slack rooms it keeps requests and opening notes as sent, delivered replies, reasoning
and tool exchanges. File lists outlive expired files.
Slack room records keep authored text, delivered replies, tool exchanges and room notices.
They exclude unsent drafts and keep messages as sent only without forwarded text.
Records and running turns are unencrypted files under the gateway's UID, removed whole by age, per-agent size or
[forgetting](#reading-back-and-pinning).

History preserves stops and uncertain or failed delivery across restarts.
Interrupted reminders run again. Durable GitHub watches survive restarts even without
chat history. They forget events when the first model request passes its budget check.
Saving that deletion prevents replay. History and traces keep their copies.

Background summaries use the route's model or `summaries.model`, outside the agent's token budget.
Neither replies nor turns wait. Failed parts stay failed.

## The ladder

Hot records replay as originals. Older records descend through summaries to metadata.
Summary and metadata rungs are text that opens the history under `[gateway: earlier conversation]`,
never executable tool calls. A picture or file shown natively splits that text into several messages.

Older records start at their pin, decider choice, fullest summary or original, in that order.
Only repacks, leaving the hot window, pin changes and a new `sessions.memory.journalProjection`
move them. Changing the projection starts every record afresh. Under `nativeOnly` every record is
hot, so none becomes a summary.

A repack starts with the newest `maxTurns` records. If they exceed their shared byte budget,
the gateway steps down attachments, then older records, aiming to leave a quarter free.
Hot records can use the full budget. Over it, the gateway cuts the older ones' tool results, oldest
first, to leave a quarter free, then drops them whole if cuts, the newest record's included, cannot
fit them. It cuts the newest only if that alone is too large.

Between repacks, older records stay byte-identical for caching, except that removing a later record
renumbers them, and the number is in their text. Late summaries wait.
Outside Slack rooms, opening notes follow history. Journaled memory notices repeat only
when they change or leave replay.

Some models reject thinking after a context change. Dekopon's OpenRouter client returns each
block only to the same model, and only if its saved digest matches the tools, preceding messages
and earlier thinking, including blocks in the same reply. It ignores cache markers, treats a
string and a single text part alike and skips blocks without digests.

With OpenRouter's `cache.style: automatic` (the default except for `anthropic/` models, which
use `explicitPrefix` by default), the next turn's first request can start with the last request
byte for byte, including instructions and tool steps. This requires unchanged model, tools,
system prompt, cache key and replayable history. Native media, repacks, cuts,
[withholding](#reading-back-and-pinning) or retries without reasoning can break that guarantee.
In shared Slack history, removing forwarded text or file lists drops the turn's reasoning.
Unsent drafts break replay at their step.

`explicitPrefix` moves cache markers as history grows, changing earlier bytes. Other backends
offer no byte guarantee. The cache key helps routing and lets the provider link turns.
It offers no isolation. Everyone in a Slack room thread shares it.

## Reading back and pinning

The model can read any rung of a retained record and pin the rung a record or attachment replays
at. A pin survives restarts but forces nothing: a repack can still step a pinned record down. Reads
enforce expiry and the same [audience](#who-the-history-replays-to) as replay.

`forgetting: on` in a route's `memory` block lets the model remove records it judges about a topic,
with summaries and pins, for every thread sharing the journal. Records withhold search results, and
reads from a turn that forgets. Slack, the trace and replies quoting a record keep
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

With `relaxed`, conversations and files survive grant changes. Even participants with fewer tools
can see others' results and files in shared threads. Fetched text can steer later turns.

With storage, registered participants in Slack group DMs and invited or followed private threads
share turns, tool results and record reads across grants. Quoted posts from unregistered speakers
can steer how the model uses a member's grants. Tool-step reasoning requires matching grants.
Private threads stay separate. Group DMs share by thread unless `memory.level: channel` pools them.
Only the current file list identifies usable files.

## Big script results

[Tool output](../crates/dekopon-gatewayd/README.md#tool-output) windows and receipts replay, never
the hidden bytes. Text attachments use the stored asset. Workspace readers share spooled files.
Capture can drop the receipt. Removing the last stored marker releases the file. Trimming replay
leaves it alone. Pool limits can evict it sooner. Sweeps spare live turns.

## Memory never grants authority

History, summaries, descriptions and pins never reach the broker as policy input; each later
capability call is a fresh proposal authorized for the person asking now.
