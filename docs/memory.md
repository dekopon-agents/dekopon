# Memory

The gateway can keep chat history in a journal and write summaries in the background, so that
neither replies nor turns wait for one. History is prompt text and never grants authority. The
[security model](security-model.md#conversation-memory-as-a-trust-surface) says what it exposes.

History preserves stops and uncertain or failed delivery across restarts. Interrupted reminders
run again and can repeat work. Durable GitHub watches survive restarts even
without chat history. Once the first model request passes its budget check and the gateway saves
the deletion of those events, a restart won't replay them. History and traces can still hold copies.

## The ladder

Older turns replay as shorter summaries, and in the end as a line of metadata. A turn takes its
first step when it leaves the newest few. After that it changes only in a repack, together with the
others, or when you pin it. A model vendor's prompt cache pays off only while the start of the
prompt stays the same, so a summary that arrives late waits for the next repack.

The start can still change between repacks: when a turn leaves the newest few, when an older record
is removed and the rest are renumbered, when a pin changes, when room runs short, or when a file
replays natively. With `cache.style: explicitPrefix` the markers themselves move as the history
grows. Nothing promises a cache hit, or how long one lasts.

Summary and metadata rungs are plain text, never tool calls, so replay can't run anything again.

- **Summaries cost money outside the agent's token budget.** They're metered, but no budget stops
  them.
- **Everyone in a Slack room's thread shares one cache key.** It tells the vendor which turns belong
  together, and keeps nobody's text apart.
- **Some models refuse their own earlier reasoning once anything before it has changed.** Dekopon's
  OpenRouter client therefore sends a reasoning block back only to the model that wrote it, and only
  while everything before it is the same.

## Attachment summaries

`summaries.attachments` sends attached images, documents or both to the summary model, even those
the agent never opened. The description that comes back is text from outside, like the file itself,
and it replays to everyone who shares the history.

## Reading back and pinning

The agent can read back any original that's still kept, and pin how it replays. A repack can step
down even a pinned record.

Forgetting removes a record with its summaries and pins, for every thread that shares the journal.
Copies stay in Slack, in traces, and in replies that quoted it. Where you turn forgetting on, anyone
the route answers can have the agent forget, and so can injected text.

## Who the history replays to

A direct message's history belongs to its sender, and a channel's to everybody in it. `paranoid`
replays it only to people with the same grants. `relaxed` shows results and files even to people
whose own grants couldn't have fetched them.

With storage on, Slack group DMs and private threads the agent was invited to or follows are shared
in the same way: every registered speaker sees the others' turns and tool results. What unregistered
people write is quoted, and can steer how the agent uses the members' grants. Even `paranoid`
shares those results. Tool reasoning requires matching grants.

Private threads stay separate. Group DMs share by thread unless `memory.level: channel` pools them.
A full group DM move can carry workspace files with it.

Anyone who shares a history can also [resume its finished
subagents](authorization.md#message-and-mail-agents), under `paranoid` only with the same grants.
