# Changelog

All notable changes to Dekopon are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Application headings map to
`vX.Y.Z` Git tags; independently versioned Helm releases retain their full
`dekopon-chart-X.Y.Z` tag name. Release dates are the annotated tagger dates.

## [Unreleased]

## [0.311.0] - 2027-01-02

### Fixed

- Followed public Slack channels and threads now quote unregistered speakers' posts before and during a turn.

## [dekopon-chart-0.99.200] - 2027-01-02

### Changed

- Chart 0.99.200 targets core v0.311.0 and renders the `v0.311.0` image tag.

## [0.310.0] - 2027-01-02

### Fixed

- ChatGPT exports now reject --quiet in every position before reading the login, so scripts cannot report success with empty output.
- Resumed helpers now explain saved effort and show how to continue on another allowed model after an HTTP 400.
- The broker now records a failed execution when storage cannot open after authorization.

## [dekopon-chart-0.99.199] - 2027-01-02

### Changed

- Chart 0.99.199 targets core v0.310.0 and renders the `v0.310.0` image tag.

## [0.309.0] - 2027-01-02

### Fixed

- Gateway check and startup now name `sessions.memory.path` when the journal directory cannot be resolved.

## [dekopon-chart-0.99.198] - 2027-01-02

### Changed

- Chart 0.99.198 targets core v0.309.0 and renders the `v0.309.0` image tag.

## [0.308.0] - 2027-01-02

### Changed

- Message trace links identify input receipts, preceding turns and capacity waits.

### Fixed

- Gateway reloads that require a restart no longer send paid model probes on every poll.
- Answering a Slack question keeps the asker's corrections together and credits other speakers' words as context.
- The broker now warns on tolerant reload when a policy names a loaded command without a constraint set.

## [dekopon-chart-0.99.197] - 2027-01-02

### Changed

- Chart 0.99.197 targets core v0.308.0 and renders the `v0.308.0` image tag.

## [0.307.0] - 2027-01-02

### Changed

- The shell guide says that writing one file from two stages of a pipeline isn't reliable.

### Fixed

- Broker check and reload now name both memory limits when one Wasm store exceeds the total.

## [dekopon-chart-0.99.196] - 2027-01-02

### Changed

- Chart 0.99.196 targets core v0.307.0 and renders the `v0.307.0` image tag.

## [0.306.0] - 2027-01-02

### Fixed

- Piped loops, groups and functions can read earlier errors from an enclosing log, and replacing the log with a sorted report no longer duplicates errors.

## [dekopon-chart-0.99.195] - 2027-01-02

### Changed

- Chart 0.99.195 targets core v0.306.0 and renders the `v0.306.0` image tag.

## [0.305.0] - 2027-01-02

### Fixed

- Helpers can see how to read the rest of a shared text file when the preview is cut short and asset cat is available.

## [dekopon-chart-0.99.194] - 2027-01-02

### Changed

- Chart 0.99.194 targets core v0.305.0 and renders the `v0.305.0` image tag.

## [0.304.0] - 2027-01-02

### Fixed

- Heart and fire now rate Slack answers sent with files, and a thumbs-up revisits the caption where enabled.

## [dekopon-chart-0.99.193] - 2027-01-02

### Changed

- Chart 0.99.193 targets core v0.304.0 and renders the `v0.304.0` image tag.

## [0.303.0] - 2027-01-01

### Changed

- Slack progress now shows the current step, count, elapsed time and ten most recent failures in one message, with checklist items when provided.

## [dekopon-chart-0.99.192] - 2027-01-01

### Changed

- Chart 0.99.192 targets core v0.303.0 and renders the `v0.303.0` image tag.

## [0.302.0] - 2027-01-01

### Fixed

- Chat now explains when the model connection ends mid-answer and tells you to try again.

## [dekopon-chart-0.99.191] - 2027-01-01

### Changed

- Chart 0.99.191 targets core v0.302.0 and renders the `v0.302.0` image tag.

## [0.301.0] - 2027-01-01

### Fixed

- A Slack DM stays stopped across a gateway restart and keeps the part of a multipart reply Slack accepted.

## [dekopon-chart-0.99.190] - 2027-01-01

### Changed

- Chart 0.99.190 targets core v0.301.0 and renders the `v0.301.0` image tag.

## [0.300.0] - 2027-01-01

### Fixed

- Discord no longer adds `[empty response]` to file-only replies with Steps.
- When only stderr feeds a pipe, grep and head keep lines sent with `>&2` in order with file errors, including inside nested pipelines.
- Shell jq returns null for slices of missing or null lists and still deletes other selected rows.
- A Slack Stop received during startup now ends the asker's earlier tagged request in a group DM or followed channel thread, even while it waits for a place.
- Slack keeps the working indicator visible when a queued thread reply from the original asker starts work.
- New chat prompts mark missing plugin images and audio as unavailable and keep tool hints for usable files.
- Discord, Telegram and WhatsApp traces now show who stopped a multipart answer when Stop prevented the next retry.
- Message and job summaries now count steps and tool calls from finished helpers in the same trace.
- False `[` and `test` comparisons no longer appear as command failures in shell traces.
- Broker check, startup and reload now report file permission problems and malformed YAML together in filename order.

## [dekopon-chart-0.99.189] - 2027-01-01

### Changed

- Chart 0.99.189 targets core v0.300.0 and renders the `v0.300.0` image tag.

## [0.299.0] - 2027-01-01

### Added

- Meter events show how many tokens each model budget restored and whether the agent or model budget refused a call.

### Changed

- Journaled one-to-one direct messages reuse unchanged team and named-memory indexes while their current titles remain visible.
- Helm setup instructions now name a separate Secret for the broker’s ChatGPT login.

### Fixed

- Gateway directory checks now name every file with invalid route settings in one run.
- Broker checks with provider storage now pass under umask 002.
- Gateway turn spans now report the journal records and bytes replayed on that turn.
- Adding a chat folder no longer triggers paid OpenRouter probes for unchanged inherited models during `check --probe --against` or reload.
- Scripts that launch background jobs now report their own duration and export the launch event as soon as the script finishes.
- Ignored Slack edits without attachments no longer extend completed answer traces.

## [dekopon-chart-0.99.188] - 2027-01-01

### Changed

- Chart 0.99.188 targets core v0.299.0 and renders the `v0.299.0` image tag.
- Helm setup instructions now name a separate Secret for the broker’s ChatGPT login.

## [0.298.0] - 2027-01-01

### Added

- Subagents return files with their answers so the starting agent can inspect or send them without running the command again.

### Fixed

- Prompt traces no longer repeat the conversation and tool definitions when a fetched image stays unchanged.
- Shell script spans now include commands, provider commands and nonzero exits from every pipeline stage.
- Completed memory searches no longer replay forgotten details, even after a restart during a later command.

### Security

- The broker now checks the chat’s current model mounts before signing each Bedrock request, including requests from turns started before a reload.

## [dekopon-chart-0.99.187] - 2027-01-01

### Changed

- Chart 0.99.187 targets core v0.298.0 and renders the `v0.298.0` image tag.

### Security

- The broker now checks the chat’s current model mounts before signing each Bedrock request, including requests from turns started before a reload.

## [0.297.0] - 2027-01-01

### Changed

- Shortened Slack answer previews now tell readers where to find the full text.

### Fixed

- OpenRouter and OpenAI-compatible calls that finish with an error now fail and retain reported usage, including usage sent after the finish.
- Saved one-line results now suggest a character range and, for complete JSON, a field selection.
- Fresh and resumed subagents now follow the chat's tool output preview and spooling settings.
- Automatic note reads no longer show a working status in followed Slack conversations that the agent declines.
- Slack checklists keep every step in order when long titles push later items past 100 characters.

## [dekopon-chart-0.99.186] - 2027-01-01

### Changed

- Chart 0.99.186 targets core v0.297.0 and renders the `v0.297.0` image tag.

## [0.296.0] - 2027-01-01

### Added

- The gateway warns once per folder when its model menu cannot reach a one-to-one Slack DM.

### Changed

- Renewing a GitHub watch now applies its branch and conclusion filters to queued runs until the turn starts.
- Bash now reminds agents to include the complete answer and relevant sources in the final reply, even after saving a note.
- `dekopon-gatewayd check` warns when unencrypted subagent conversations and tool results can survive a restart without a chat journal.

### Fixed

- Replaying a shortened file fetch no longer gives a quoted exit code priority over the file preview.
- Inspect and settings use the watching Slack DM’s model, limits and defaults for comments and their reminders while keeping personal changes with the writer.
- Failure traces and helper errors now distinguish step limits, too many tool calls in one step and interrupted or timed-out model calls.
- Built-in jq now stops at the first result per array item in direct `|=` updates, keeping nulls and dropping items with no result.
- Reminder delivery traces show when a slow check was scheduled or its watch expired, even after a restart.

## [dekopon-chart-0.99.185] - 2027-01-01

### Changed

- Chart 0.99.185 targets core v0.296.0 and renders the `v0.296.0` image tag.

## [0.295.0] - 2027-01-01

### Fixed

- Bedrock retries temporary AWS web identity login failures returned as HTTP 400 before sending the prompt.

## [dekopon-chart-0.99.184] - 2027-01-01

### Changed

- Chart 0.99.184 targets core v0.295.0 and renders the `v0.295.0` image tag.

## [0.294.0] - 2027-01-01

### Changed

- Scripts silently ignore `as` on routes without participants.

### Fixed

- GitHub turn summaries now identify the triggering event and show the batch count when events are combined.
- A thumbs-down with any supported skin tone now ends a Slack follow.
- A refused chat decline no longer tells the model that no tools ran after it dropped an unsent reply.

## [dekopon-chart-0.99.183] - 2027-01-01

### Changed

- Chart 0.99.183 targets core v0.294.0 and renders the `v0.294.0` image tag.

## [0.293.0] - 2026-12-31

### Changed

- New quotes from unregistered Slack speakers use a stable label per history instead of their Slack account ID.

### Fixed

- Conversation trace searches now include alerts posted directly by watches and repeating checks.

## [dekopon-chart-0.99.182] - 2026-12-31

### Changed

- Chart 0.99.182 targets core v0.293.0 and renders the `v0.293.0` image tag.

## [0.292.0] - 2026-12-31

### Added

- The shell's jq reads plain text one line at a time with `-R` or as one string including final newlines with `-Rs`.

## [dekopon-chart-0.99.181] - 2026-12-31

### Changed

- Chart 0.99.181 targets core v0.292.0 and renders the `v0.292.0` image tag.

## [0.291.0] - 2026-12-31

### Fixed

- Built-in jq preserves empty arrays in depth-limited `flatten` and keeps only the first result per array entry in `map_values`.

## [dekopon-chart-0.99.180] - 2026-12-31

### Changed

- Chart 0.99.180 targets core v0.291.0 and renders the `v0.291.0` image tag.

## [0.290.0] - 2026-12-31

### Fixed

- When a helper reaches its model's token limit, its parent sees how to continue on another allowed model with the saved tool results.

## [dekopon-chart-0.99.179] - 2026-12-31

### Changed

- Chart 0.99.179 targets core v0.290.0 and renders the `v0.290.0` image tag.

## [0.289.0] - 2026-12-31

### Fixed

- Chat now tells people the operator must fix a rejected ChatGPT refresh grant instead of asking them to retry.
- Gateway memory warnings now distinguish shared workspaces from per-thread chat history and account for inherited levels.
- A malformed decline or drop no longer tells the model that nothing ran after it successfully dropped a reply.

## [dekopon-chart-0.99.178] - 2026-12-31

### Changed

- Chart 0.99.178 targets core v0.289.0 and renders the `v0.289.0` image tag.

## [0.288.0] - 2026-12-31

### Fixed

- The gateway reports when a follow ends during a reply without blaming storage.

## [dekopon-chart-0.99.177] - 2026-12-31

### Changed

- Chart 0.99.177 targets core v0.288.0 and renders the `v0.288.0` image tag.

## [0.287.0] - 2026-12-31

### Added

- Gateway telemetry links reminders, repeating checks and watches to due times, delivery turns, cancellations and endings.

## [dekopon-chart-0.99.176] - 2026-12-31

### Changed

- Chart 0.99.176 targets core v0.287.0 and renders the `v0.287.0` image tag.

## [0.286.0] - 2026-12-31

### Added

- `dekopon-console access` shows whose conversation history can influence each speaker’s answers.

## [dekopon-chart-0.99.175] - 2026-12-31

### Changed

- Chart 0.99.175 targets core v0.286.0 and renders the `v0.286.0` image tag.

## [0.285.0] - 2026-12-31

### Added

- Resume a finished subagent on another allowed model with `dekopon agent message --model`, keeping its tool results.

## [dekopon-chart-0.99.174] - 2026-12-31

### Changed

- Chart 0.99.174 targets core v0.285.0 and renders the `v0.285.0` image tag.

## [0.284.0] - 2026-12-31

### Fixed

- Failed chat and file summaries now show the final attempt’s reported token counts in the meter event.

## [dekopon-chart-0.99.173] - 2026-12-31

### Changed

- Chart 0.99.173 targets core v0.284.0 and renders the `v0.284.0` image tag.

## [0.283.0] - 2026-12-31

### Fixed

- Shell groups and functions keep lines sent to an inherited stderr log in operand order with file errors, including in pipelines.

## [dekopon-chart-0.99.172] - 2026-12-31

### Changed

- Chart 0.99.172 targets core v0.283.0 and renders the `v0.283.0` image tag.

## [0.282.0] - 2026-12-31

### Fixed

- Restarting the gateway before a background job reports a removed upload no longer lets a new file reuse that number.

## [dekopon-chart-0.99.171] - 2026-12-31

### Changed

- Chart 0.99.171 targets core v0.282.0 and renders the `v0.282.0` image tag.

## [0.281.0] - 2026-12-31

### Fixed

- `wake when` keeps the full interval between checks across restarts and gives up at the deadline when no further check fits.

## [dekopon-chart-0.99.170] - 2026-12-31

### Changed

- Chart 0.99.170 targets core v0.281.0 and renders the `v0.281.0` image tag.

## [0.280.0] - 2026-12-31

### Fixed

- Shell jq `del` and `delpaths` no longer remove extra rows when a slice overlaps another selection.

## [dekopon-chart-0.99.169] - 2026-12-31

### Changed

- Chart 0.99.169 targets core v0.280.0 and renders the `v0.280.0` image tag.

## [0.279.0] - 2026-12-31

### Fixed

- A loop at the end of a pipeline can read, replace or append to its enclosing group’s or function’s error log between commands.

## [dekopon-chart-0.99.168] - 2026-12-31

### Changed

- Chart 0.99.168 targets core v0.279.0 and renders the `v0.279.0` image tag.

## [0.278.0] - 2026-12-31

### Fixed

- Commands and background jobs in a shell group or function can copy, append to or replace its error log after earlier commands write to it.

## [dekopon-chart-0.99.167] - 2026-12-31

### Changed

- Chart 0.99.167 targets core v0.278.0 and renders the `v0.278.0` image tag.

## [0.277.0] - 2026-12-31

### Fixed

- Chat file fetches now name the file and report invalid UTF-8 instead of silently replacing bytes in text or previews.
- The prompt and `asset ls` now keep video and audio filenames when the model cannot play the clips.

## [dekopon-chart-0.99.166] - 2026-12-31

### Changed

- Chart 0.99.166 targets core v0.277.0 and renders the `v0.277.0` image tag.

## [0.276.0] - 2026-12-31

### Fixed

- Shell jq updates that remove an array slice now edit or delete the other selected rows without shifting their positions.

## [dekopon-chart-0.99.165] - 2026-12-31

### Changed

- Chart 0.99.165 targets core v0.276.0 and renders the `v0.276.0` image tag.

## [0.275.0] - 2026-12-31

### Fixed

- Shell jq assignments and setpath create missing parents and extend arrays with null padding. Empty updates keep later writes on selected rows.

## [dekopon-chart-0.99.164] - 2026-12-31

### Changed

- Chart 0.99.164 targets core v0.275.0 and renders the `v0.275.0` image tag.

## [0.274.0] - 2026-12-31

### Fixed

- awk compares numeric field keys against numeric thresholds while keeping quoted and computed string keys distinct.

## [dekopon-chart-0.99.163] - 2026-12-31

### Changed

- Chart 0.99.163 targets core v0.274.0 and renders the `v0.274.0` image tag.

## [0.273.0] - 2026-12-31

### Fixed

- Shell grep honors explicit before and after counts regardless of where -C appears and separates disjoint groups even with zero context.

## [dekopon-chart-0.99.162] - 2026-12-31

### Changed

- Chart 0.99.162 targets core v0.273.0 and renders the `v0.273.0` image tag.

## [0.272.0] - 2026-12-31

### Fixed

- Reopening a chat no longer brings back an unsent caption when the agent declines to add text but sends a file or an earlier reply.
- Shell jq `del` and `delpaths` now remove the original array positions selected in one call, even when an earlier deletion would shift a later row.

## [dekopon-chart-0.99.161] - 2026-12-31

### Changed

- Chart 0.99.161 targets core v0.272.0 and renders the `v0.272.0` image tag.

## [0.271.0] - 2026-12-31

### Fixed

- A Slack Stop sent during downtime now ends the asker's resumed request, including work it starts before catch-up.
- The prompt and `asset ls` now direct agents to use oversized Slack and Discord audio as command inputs.
- Shell jq from_entries preserves named keys and capitalized values and rejects invalid keys before downstream filters run.

## [dekopon-chart-0.99.160] - 2026-12-31

### Changed

- Chart 0.99.160 targets core v0.271.0 and renders the `v0.271.0` image tag.

## [0.270.0] - 2026-12-31

### Fixed

- Restoring a disabled agent’s reminders respects recorded delivery and keeps the original due time on budget notices.

## [dekopon-chart-0.99.159] - 2026-12-31

### Changed

- Chart 0.99.159 targets core v0.270.0 and renders the `v0.270.0` image tag.

## [0.269.0] - 2026-12-31

### Fixed

- Shell output redirects open in order and stop the command on failure without erasing independent log entries from filename helpers.
- Shell jq now reports a type error when a filter indexes an object with a non-string key, so scripts can distinguish an error response from an empty list.

## [dekopon-chart-0.99.158] - 2026-12-31

### Changed

- Chart 0.99.158 targets core v0.269.0 and renders the `v0.269.0` image tag.

## [0.268.0] - 2026-12-31

### Changed

- With durable storage, agents can edit or delete their confirmed Slack posts in the same conversation after a gateway restart.

### Fixed

- Budget notices after a gateway restart now account for every outstanding job and distinguish interrupted jobs from finished ones.
- Agents report unconfirmed chat posts, file deliveries, edits and deletions even when a reply would otherwise be optional.

## [dekopon-chart-0.99.157] - 2026-12-31

### Changed

- Chart 0.99.157 targets core v0.268.0 and renders the `v0.268.0` image tag.

## [0.267.0] - 2026-12-31

### Fixed

- Shell builtins keep leading equals signs in attached short option values such as `cut -d=` and `grep -e=fast`.
- Shell `printf -v` now reports the unsupported option and suggests a working assignment instead of printing the flag and succeeding.
- Replayed script results warn when output was cut and keep the failed command and real exit whenever they fit.
- The shell's jq `join` leaves null fields empty and rejects nested arrays and objects.
- Running chats explain revoked agent access and stop refused appends and xargs commands with status 127.
- Agents remember confirmed Slack, Discord and WhatsApp posts when they decline a final reply, without replaying unsent final text.
- Chat summary requests keep questions, answers, tool exchanges and earlier summary parts separate.
- Discord and Telegram stop retrying refused logins even when the response body is unreadable or carries a different service code.
- A Slack Stop sent during gateway downtime ends a follow even when the interrupted turn asked to stay before it answered.
- Shell pipelines that combine stdout and stderr now keep lines sent with `>&2` in order with file errors.
- After a restart, a helper can message each saved child of its interrupted background work without confusing it with children from earlier scripts.
- Slack message summaries keep the visible preview’s timestamp and excerpt when a streamed answer ends early.
- Discord and WhatsApp posts now warn against repeating a possibly delivered message after a refused retry and report when a deadline prevented delivery.
- Removing the only watched link with news no longer silences a finished job’s report after a restart.

## [dekopon-chart-0.99.156] - 2026-12-31

### Changed

- Chart 0.99.156 targets core v0.267.0 and renders the `v0.267.0` image tag.

## [0.266.0] - 2026-12-31

### Fixed

- Telegram bots no longer answer or stop work when a message names a longer username that starts with their handle.
- Restarting a durable gateway after a live refill change preserves the token credit earned at the previous rate.
- Chat file lists now point agents to commands for plugin images and audio over the model's 8 MiB limit.
- Stop now holds back the rest of a long Discord, Telegram or WhatsApp reply, including during a rate-limit wait.
- The broker now logs recovery when unreadable settings become valid again, even if the file returns unchanged.

## [dekopon-chart-0.99.155] - 2026-12-31

### Changed

- Chart 0.99.155 targets core v0.266.0 and renders the `v0.266.0` image tag.

## [0.265.0] - 2026-12-31

### Fixed

- Discord and Telegram now ask users to resend unreadable stickers and polls in direct messages as text or a photo.
- Failed OpenAI-compatible chat completions now count reported tokens in traces and budgets even when an error accompanies usage or tool arguments are truncated.
- After a restart, agents see a warning when interrupted script arguments were shortened instead of a bash call with a byte count.
- Renewing a GitHub workflow watch no longer checks or reports waiting runs excluded by the new branch selection unless another link still matches.
- Broker check, startup and reload now name all malformed YAML fragments in one refusal.
- Reminders set by watched GitHub comments now reach the original Slack DM after a gateway restart.
- Stopping a Slack thread request after its waiting status or reaction appeared now posts the stopped line once.
- Forwarded Discord files open after their links expire, including when a reply quotes the forward.

## [dekopon-chart-0.99.154] - 2026-12-31

### Changed

- Chart 0.99.154 targets core v0.265.0 and renders the `v0.265.0` image tag.

## [0.264.0] - 2026-12-31

### Fixed

- Agents now see that dropping reply text or declining a reply still sends queued files.
- Model stream starts and pings no longer clear the retry countdown or delay an eligible backup.
- An empty model account that returns HTTP 429 without a wait no longer delays a backup model or the out-of-credit reply.

## [dekopon-chart-0.99.153] - 2026-12-31

### Changed

- Chart 0.99.153 targets core v0.264.0 and renders the `v0.264.0` image tag.

## [0.263.0] - 2026-12-31

### Changed

- `jobs --help` shows how to match each background check to its output and exit status by job number.

### Fixed

- Background job summaries show the start of the final output line even when a short preview leaves it out.
- Empty redirection names now stop a command or group before it runs.
- Messaging a helper now says when its model is unavailable in this chat and keeps the helper ready to resume when the mount returns.
- The gateway file list tells agents when an upload exceeds the transfer limit and suggests asking for a smaller upload or an extract.

## [dekopon-chart-0.99.152] - 2026-12-31

### Changed

- Chart 0.99.152 targets core v0.263.0 and renders the `v0.263.0` image tag.

## [0.262.0] - 2026-12-31

### Added

- Slack and Discord answer templates can use `was_hot` to distinguish a first cache hit, a cold start and an unknown result.

### Fixed

- Shell jq `fromjson` no longer emits the numeric prefix of malformed text such as `100%` or `0x10`.

## [dekopon-chart-0.99.151] - 2026-12-31

### Changed

- Chart 0.99.151 targets core v0.262.0 and renders the `v0.262.0` image tag.

## [0.261.0] - 2026-12-31

### Fixed

- Piped shell commands, loops and conditions now receive the text of script-written files read by `$(cat file)`.

## [dekopon-chart-0.99.150] - 2026-12-31

### Changed

- Chart 0.99.150 targets core v0.261.0 and renders the `v0.261.0` image tag.

## [0.260.0] - 2026-12-31

### Changed

- Other chats can take pending file delivery notices while the gateway pins a stored file.

## [dekopon-chart-0.99.149] - 2026-12-31

### Changed

- Chart 0.99.149 targets core v0.260.0 and renders the `v0.260.0` image tag.

## [0.259.0] - 2026-12-31

### Changed

- Trace spans `gateway.session` → `gateway.turn` and `prompt.model_turn` → `prompt.step`.
- Span and event field `model.turn` → `step.number` and accounting event `accounting.model.turn` → `accounting.step`, including its audit label.
- `gateway.session.cache_key`, `gateway.session.cancelled`, `gateway.session.failed`, `gateway.session.refused`, `gateway.session.rejected`, `gateway.session.stop.ignored`, `gateway.session.stop.requested` and `gateway.session.task.failed` now use the `gateway.turn.` prefix with the same suffixes, including matching audit labels. `gateway.sessions.abandoned` → `gateway.turns.abandoned`.

## [dekopon-chart-0.99.148] - 2026-12-31

### Changed

- Chart 0.99.148 targets core v0.259.0 and renders the `v0.259.0` image tag.

## [0.258.0] - 2026-12-31

### Added

- Chat folders can restrict which models serve turns, subagents, jobs, wakes and summaries.

## [dekopon-chart-0.99.147] - 2026-12-31

### Changed

- Chart 0.99.147 targets core v0.258.0 and renders the `v0.258.0` image tag.

## [0.257.0] - 2026-12-31

### Changed

- Replace top-level `privateThreadModels` with `menu` on the corresponding Slack route folders when upgrading. A connection menu reaches named and unnamed DMs even when the agent changes. Set `menu: []` to clear it.

## [dekopon-chart-0.99.146] - 2026-12-31

### Changed

- Chart 0.99.146 targets core v0.257.0 and renders the `v0.257.0` image tag.

## [0.256.0] - 2026-12-30

### Fixed

- The gateway shows the folder map example for old route lists even when transport indicators come first, and warns when no connection has an agent after inheritance.

## [dekopon-chart-0.99.145] - 2026-12-30

### Changed

- Chart 0.99.145 targets core v0.256.0 and renders the `v0.256.0` image tag.

## [0.255.0] - 2026-12-30

### Fixed

- The gateway no longer warns that an ignored trigger could start a turn on every message.

## [dekopon-chart-0.99.144] - 2026-12-30

### Changed

- Chart 0.99.144 targets core v0.255.0 and renders the `v0.255.0` image tag.

## [0.254.0] - 2026-12-30

### Changed

- **Breaking gateway settings.** Replace `routes: [{transport: acme, conversation: {kind: [directMessage]}, agent: helper}]` with `routes: {/slack/acme/dm: {agent: helper}}`. Move transport `indicators` to `/slack/acme`. Routes inherit settings and traces identify the string `folder` instead of a numeric `route`.

## [dekopon-chart-0.99.143] - 2026-12-30

### Changed

- Chart 0.99.143 targets core v0.254.0 and renders the `v0.254.0` image tag.
- **Breaking gateway settings.** Replace `routes: [{transport: acme, conversation: {kind: [directMessage]}, agent: helper}]` with `routes: {/slack/acme/dm: {agent: helper}}`. Move transport `indicators` to `/slack/acme`. Routes inherit settings and traces identify the string `folder` instead of a numeric `route`.

## [0.253.0] - 2026-12-30

### Changed

- Doubtful route settings now start with warnings. A primary model can have ordered backups without stickiness.

### Removed

- Breaking change. Move sessions.indicators to transports[].indicators or routes[].indicators. Move hotTurns, summaries, capture and selection from sessions.memory.agents.<agent> to routes[].memory. Per-agent retention stays.

## [dekopon-chart-0.99.142] - 2026-12-30

### Changed

- Chart 0.99.142 targets core v0.253.0 and renders the `v0.253.0` image tag.

## [0.252.0] - 2026-12-30

### Fixed

- Reloading agent and model token limits together can no longer admit a call that both configurations refuse.

## [dekopon-chart-0.99.141] - 2026-12-30

### Changed

- Chart 0.99.141 targets core v0.252.0 and renders the `v0.252.0` image tag.

## [0.251.0] - 2026-12-30

### Changed

- Breaking gateway settings change. Replace `models: [{name: local, kind: openaiCompatible, endpoint: 'http://127.0.0.1:8080/v1', model: qwen, timeoutMs: 15000}]` with `models: {local: {kind: openaiCompatible, endpoint: 'http://127.0.0.1:8080/v1', model: qwen, timeoutMs: 15000}}`. Set `model` on routes whose agent class matches several models.

## [dekopon-chart-0.99.140] - 2026-12-30

### Changed

- Chart 0.99.140 targets core v0.251.0 and renders the `v0.251.0` image tag.
- Breaking gateway settings change. Replace `models: [{name: local, kind: openaiCompatible, endpoint: 'http://127.0.0.1:8080/v1', model: qwen, timeoutMs: 15000}]` with `models: {local: {kind: openaiCompatible, endpoint: 'http://127.0.0.1:8080/v1', model: qwen, timeoutMs: 15000}}`. Set `model` on routes whose agent class matches several models.

## [0.250.0] - 2026-12-30

### Added

- Set a shared rolling or fixed token limit for a model alongside agent budgets with `metering.models`.

## [dekopon-chart-0.99.139] - 2026-12-30

### Changed

- Chart 0.99.139 targets core v0.250.0 and renders the `v0.250.0` image tag.

## [0.249.0] - 2026-12-30

### Fixed

- Stopping a Slack follow survives a gateway restart while earlier requests are running or queued, and newer tags can still start a follow.

## [dekopon-chart-0.99.138] - 2026-12-30

### Changed

- Chart 0.99.138 targets core v0.249.0 and renders the `v0.249.0` image tag.

## [0.248.0] - 2026-12-30

### Added

- Bedrock models can use a broker-signed AWS role without giving the gateway AWS signing keys.

## [dekopon-chart-0.99.137] - 2026-12-30

### Changed

- Chart 0.99.137 targets core v0.248.0 and renders the `v0.248.0` image tag.

## [0.247.0] - 2026-12-30

### Fixed

- Message summaries now report Stops delivered by the progress worker and include the reply ID when available.
- Slack waits for stopped jobs and group invitations to be removed before confirming a Stop or advancing catch-up.

## [dekopon-chart-0.99.136] - 2026-12-30

### Changed

- Chart 0.99.136 targets core v0.247.0 and renders the `v0.247.0` image tag.

## [0.246.0] - 2026-12-30

### Changed

- Claude chats on Bedrock request prompt caching for repeated input.

### Fixed

- Bedrock budgets and traces include cached input and account for generation interrupted by throttling.

## [dekopon-chart-0.99.135] - 2026-12-30

### Changed

- Chart 0.99.135 targets core v0.246.0 and renders the `v0.246.0` image tag.

## [0.245.0] - 2026-12-30

### Changed

- Slack progress cards show the current remark where live text is enabled, model waits and switches, helper outcomes and restart progress.

## [dekopon-chart-0.99.134] - 2026-12-30

### Changed

- Chart 0.99.134 targets core v0.245.0 and renders the `v0.245.0` image tag.

## [0.244.0] - 2026-12-30

### Added

- Filter turns, helper spans and model calls by `gen_ai.conversation.id` to follow one conversation.

## [dekopon-chart-0.99.133] - 2026-12-30

### Changed

- Chart 0.99.133 targets core v0.244.0 and renders the `v0.244.0` image tag.

## [0.243.0] - 2026-12-30

### Changed

- Running turns and jobs follow the durable session sync setting and import existing recovery files on startup.

## [dekopon-chart-0.99.132] - 2026-12-30

### Changed

- Chart 0.99.132 targets core v0.243.0 and renders the `v0.243.0` image tag.

## [0.242.0] - 2026-12-30

### Fixed

- Shared shell logs preserve the order of output and file errors from the last stage of a pipeline.

## [dekopon-chart-0.99.131] - 2026-12-30

### Changed

- Chart 0.99.131 targets core v0.242.0 and renders the `v0.242.0` image tag.

## [0.241.0] - 2026-12-30

### Added

- Operators can set `asset.maxFileBytes` from 1 byte to 40 MiB per plugin file, with an 8 MiB default.
- The shell’s jq supports @tsv and @csv for arrays of scalar values.

### Fixed

- Slack desktop keeps expanded progress cards and step details open as work updates and finishes.
- After a restart, the gateway tells agents to check earlier messages for a finished job’s output before running it again.

## [dekopon-chart-0.99.130] - 2026-12-30

### Added

- Operators can set `asset.maxFileBytes` from 1 byte to 40 MiB per plugin file, with an 8 MiB default.

### Changed

- Chart 0.99.130 targets core v0.241.0 and renders the `v0.241.0` image tag.

## [0.240.0] - 2026-12-30

### Fixed

- WhatsApp receive traces identify refused message types and declared file formats when they fit the 100-byte token limit.
- Broker refusals show login families with a ROLE placeholder instead of a wildcard.

## [dekopon-chart-0.99.129] - 2026-12-30

### Changed

- Chart 0.99.129 targets core v0.240.0 and renders the `v0.240.0` image tag.

## [0.239.0] - 2026-12-30

### Changed

- Removed the event and shell.event log fields. Search for the dotted message in console JSON or the exported log body or event name.

## [dekopon-chart-0.99.128] - 2026-12-30

### Changed

- Chart 0.99.128 targets core v0.239.0 and renders the `v0.239.0` image tag.
- Removed the event and shell.event log fields. Search for the dotted message in console JSON or the exported log body or event name.

## [0.238.0] - 2026-12-29

### Fixed

- Provider sync for a replacement pod leaves the running broker available to finish active answers.

## [dekopon-chart-0.99.127] - 2026-12-29

### Changed

- Chart 0.99.127 targets core v0.238.0 and renders the `v0.238.0` image tag.

### Fixed

- Provider sync for a replacement pod leaves the running broker available to finish active answers.

## [0.237.0] - 2026-12-29

### Fixed

- Signed logins can send Kubernetes patches and other typed, buffered bodies without changing their bytes or Content-Type.

## [dekopon-chart-0.99.126] - 2026-12-29

### Changed

- Chart 0.99.126 targets core v0.237.0 and renders the `v0.237.0` image tag.

## [0.236.0] - 2026-12-29

### Added

- Providers can declare more than 64 individually authorized actions in a table when they share an input type, needs and runner.

## [dekopon-chart-0.99.125] - 2026-12-29

### Changed

- Chart 0.99.125 targets core v0.236.0 and renders the `v0.236.0` image tag.

## [0.235.0] - 2026-12-29

### Changed

- Broker help and refusals count action lists over 1,536 bytes and point to `cap --list`.

## [dekopon-chart-0.99.124] - 2026-12-29

### Changed

- Chart 0.99.124 targets core v0.235.0 and renders the `v0.235.0` image tag.

## [0.234.0] - 2026-12-29

### Fixed

- Message and job summaries count failed commands in nested provider scripts even when the tool succeeds.

## [dekopon-chart-0.99.123] - 2026-12-29

### Changed

- Chart 0.99.123 targets core v0.234.0 and renders the `v0.234.0` image tag.

## [0.233.0] - 2026-12-29

### Added

- Message and job summaries show outcomes, usage, failed commands and related traces in telemetry.

## [dekopon-chart-0.99.122] - 2026-12-29

### Changed

- Chart 0.99.122 targets core v0.233.0 and renders the `v0.233.0` image tag.

## [0.232.0] - 2026-12-29

### Changed

- The broker skips counting workspace files on the first start after a clean stop.
- Computing plugins pause less often, so long computations finish sooner; a short request beside them can wait a few milliseconds longer.

## [dekopon-chart-0.99.121] - 2026-12-29

### Changed

- Chart 0.99.121 targets core v0.232.0 and renders the `v0.232.0` image tag.

## [0.231.0] - 2026-12-29

### Fixed

- Caller-cancelled provider reads no longer appear as provider failures in broker traces.

## [dekopon-chart-0.99.120] - 2026-12-29

### Changed

- Chart 0.99.120 targets core v0.231.0 and renders the `v0.231.0` image tag.

## [0.230.0] - 2026-12-29

### Changed

- Broker traces show command grant refusals on the invocation, omit three empty spans and link policy questions to the requests that asked them.

## [dekopon-chart-0.99.119] - 2026-12-29

### Changed

- Chart 0.99.119 targets core v0.230.0 and renders the `v0.230.0` image tag.

## [0.229.0] - 2026-12-29

### Changed

- Step spans distinguish missing resources, refusals, limits and cancellations from faults.

## [dekopon-chart-0.99.118] - 2026-12-29

### Changed

- Chart 0.99.118 targets core v0.229.0 and renders the `v0.229.0` image tag.

## [0.228.0] - 2026-12-29

### Fixed

- Completed helpers keep their results when the parent runs out of calls or time. The parent sees its limit separately.

## [dekopon-chart-0.99.117] - 2026-12-29

### Changed

- Chart 0.99.117 targets core v0.228.0 and renders the `v0.228.0` image tag.

## [0.227.0] - 2026-12-29

### Added

- A checked GitHub App example for two installations, repository-scoped reads and separate REST and Git fetch bindings.

## [dekopon-chart-0.99.116] - 2026-12-29

### Changed

- Chart 0.99.116 targets core v0.227.0 and renders the `v0.227.0` image tag.

## [0.226.0] - 2026-12-29

### Added

- Broker configuration checks name commands missing required HTTP access or the required storage interface.

### Changed

- Use `record --help` to read, pin, unpin, find and forget conversation records in shell scripts.

### Removed

- **Breaking:** Delete `githubRunsWithoutPullRequest` from GitHub routes before upgrading. Passing runs outside pull requests now reach the agent.

## [dekopon-chart-0.99.115] - 2026-12-29

### Changed

- Chart 0.99.115 targets core v0.226.0 and renders the `v0.226.0` image tag.

## [0.225.0] - 2026-12-29

### Changed

- Shell and subagent help show how to run independent reads and reviews together and save a job’s report past the script deadline.

### Fixed

- Mapped GitHub comment writers can send messages and pictures to running helpers their turns started.

## [dekopon-chart-0.99.114] - 2026-12-29

### Changed

- Chart 0.99.114 targets core v0.225.0 and renders the `v0.225.0` image tag.

## [0.224.0] - 2026-12-29

### Added

- Subagents can run shell commands in parallel with `&` and collect results with `wait` before answering.
- Shell scripts can read files with `< NAME`, capture text with `$(< NAME)` and pipe both output streams with `|&`.

### Changed

- The gateway reads named memories concurrently and scans Slack group DM history while waiting for broker capabilities.

## [dekopon-chart-0.99.113] - 2026-12-29

### Changed

- Chart 0.99.113 targets core v0.224.0 and renders the `v0.224.0` image tag.

## [0.223.0] - 2026-12-29

### Changed

- The chart checks the broker's startup and the gateway's webhook port every second, with the same overall deadlines. If your values override only one of `broker.startupProbe.periodSeconds` or `failureThreshold`, set both.
- Gateway progress sleeps between updates and keeps Stop and answer delivery responsive during slow indicator calls.
- Scheduled checks and digests inherit configured grants. Use Cedar action groups to restrict probe commands.

### Removed

- Provider effect and risk labels and implicit read-only groups. Older brokers require the labels, so roll back new SDK provider pins when rolling back the broker.

## [dekopon-chart-0.99.112] - 2026-12-29

### Changed

- Chart 0.99.112 targets core v0.223.0 and renders the `v0.223.0` image tag.
- The chart checks the broker's startup and the gateway's webhook port every second, with the same overall deadlines. If your values override only one of `broker.startupProbe.periodSeconds` or `failureThreshold`, set both.

## [0.222.0] - 2026-12-29

### Changed

- The broker counts up to eight workspaces at once to shorten startup.
- Bare wait returns 0 after collecting jobs, xargs follows GNU failure statuses, and expansion assertions in command substitutions follow Bash.
- The broker speeds up session listings and permission checks by skipping Cedar policies whose action cannot match.

## [dekopon-chart-0.99.111] - 2026-12-29

### Changed

- Chart 0.99.111 targets core v0.222.0 and renders the `v0.222.0` image tag.

## [0.221.0] - 2026-12-29

### Changed

- Repeated commands skip redundant storage flushes and avoid copying provider manifests for audit records.

## [dekopon-chart-0.99.110] - 2026-12-29

### Changed

- Chart 0.99.110 targets core v0.221.0 and renders the `v0.221.0` image tag.

## [0.220.0] - 2026-12-29

### Added

- Job notices, waits, result reads and helper reports name failed commands even when the job succeeds, including saved helper failures after a restart.

## [dekopon-chart-0.99.109] - 2026-12-29

### Changed

- Chart 0.99.109 targets core v0.220.0 and renders the `v0.220.0` image tag.

## [0.219.0] - 2026-12-29

### Changed

- The broker uses aws-sigv4 to sign reads from AWS Secrets Manager and SSM Parameter Store.

## [dekopon-chart-0.99.108] - 2026-12-29

### Changed

- Chart 0.99.108 targets core v0.219.0 and renders the `v0.219.0` image tag.

## [0.218.0] - 2026-12-29

### Changed

- A successful in-process gateway stop leaves the durable store ready to reopen.

### Fixed

- After Stop interrupts a script or a model retry delay, the agent can recover waited job output even when all background slots were busy.
- Shutdown preserves a confirmed restart notice and any visible answer even when a formatting edit or journal worker stalls.

## [dekopon-chart-0.99.107] - 2026-12-29

### Changed

- Chart 0.99.107 targets core v0.218.0 and renders the `v0.218.0` image tag.

## [0.217.0] - 2026-12-29

### Changed

- Model, tool and web spans use OpenTelemetry attributes and kinds. Token counts are integers and missing counts stay absent.

### Removed

- The posted working message, custom Stop buttons, Slack `experience`, `indicators.mode`, `indicators.status`, `indicators.typing`, `indicators.statusText`, `indicators.cancelButton`, `indicators.keepAlive`, `indicators.templates`, `indicators.conversations`, and the `message` and `auto` values of `indicators.progress`.

## [dekopon-chart-0.99.106] - 2026-12-29

### Changed

- Chart 0.99.106 targets core v0.217.0 and renders the `v0.217.0` image tag.

### Removed

- The posted working message, custom Stop buttons, Slack `experience`, `indicators.mode`, `indicators.status`, `indicators.typing`, `indicators.statusText`, `indicators.cancelButton`, `indicators.keepAlive`, `indicators.templates`, `indicators.conversations`, and the `message` and `auto` values of `indicators.progress`.

## [0.216.0] - 2026-12-29

### Added

- Bash tool results name provider commands that wrote an error and failed while the script continued without testing their status.

## [dekopon-chart-0.99.105] - 2026-12-29

### Changed

- Chart 0.99.105 targets core v0.216.0 and renders the `v0.216.0` image tag.

## [0.215.0] - 2026-12-29

### Changed

- Each requested tool call appears under its model turn, including refusals and skipped calls. Prompt limits appear on gateway sessions and helpers.

## [dekopon-chart-0.99.104] - 2026-12-29

### Changed

- Chart 0.99.104 targets core v0.215.0 and renders the `v0.215.0` image tag.

## [0.214.0] - 2026-12-29

### Changed

- Shell failures distinguish temporary shortages (75), timeouts (124), refusals (126) and uncertain outcomes (5). Storage failures explain the limit and what stayed saved.

### Fixed

- Provider-started scripts return diagnostics on stderr so warnings leave stdout usable as data.

## [dekopon-chart-0.99.103] - 2026-12-29

### Changed

- Chart 0.99.103 targets core v0.214.0 and renders the `v0.214.0` image tag.

## [0.213.0] - 2026-12-29

### Added

- Shell scripts can number lines with `nl`, transform characters with `tr`, inspect commands with `command -v` and `type`, and bypass functions with `command`.

## [dekopon-chart-0.99.102] - 2026-12-29

### Changed

- Chart 0.99.102 targets core v0.213.0 and renders the `v0.213.0` image tag.

## [0.212.0] - 2026-12-29

### Added

- The broker configuration check can mount separate CA files for multiple hosts from one projected volume.

### Fixed

- Explain when a progress note is dropped, a follow cannot change the chat, or a chat file lookup fails.
- Gateway control distinguishes unsent requests from lost replies and explains how to check subagent work and saved settings.

## [dekopon-chart-0.99.101] - 2026-12-29

### Added

- The broker configuration check can mount separate CA files for multiple hosts from one projected volume.

### Changed

- Chart 0.99.101 targets core v0.212.0 and renders the `v0.212.0` image tag.

## [0.211.0] - 2026-12-29

### Changed

- Background jobs and their starters name each other’s traces, and helper spans show the agent and original task preview.

### Fixed

- Long command errors keep their beginning and end, and interrupted commands show the stderr they wrote before stopping.
- Gateways clear stale Fauxlack discovery folders left by killed processes when announcing themselves.

## [dekopon-chart-0.99.100] - 2026-12-29

### Changed

- Chart 0.99.100 targets core v0.211.0 and renders the `v0.211.0` image tag.

## [0.210.0] - 2026-12-29

### Fixed

- Shell script and enclosing command spans now cover their children through completion or timeout.

## [dekopon-chart-0.99.99] - 2026-12-29

### Changed

- Chart 0.99.99 targets core v0.210.0 and renders the `v0.210.0` image tag.

## [0.209.0] - 2026-12-29

### Fixed

- Quoted record and attachment summaries now show where to resume without skipping text.

## [dekopon-chart-0.99.98] - 2026-12-29

### Changed

- Chart 0.99.98 targets core v0.209.0 and renders the `v0.209.0` image tag.

## [0.208.0] - 2026-12-29

### Changed

- A separate journal entry keeps GitHub attribution distinct from member requests. Back up affected histories before rollback because older gateways delete them even after watch cancellation.

### Fixed

- Broker configuration checks now report missing constraint sets for loaded commands named through configured action groups.

## [dekopon-chart-0.99.97] - 2026-12-29

### Changed

- Chart 0.99.97 targets core v0.208.0 and renders the `v0.208.0` image tag.

## [0.207.0] - 2026-12-29

### Added

- Agents can share selected chat files with subagents using repeatable `--asset` flags on spawn and message.

### Fixed

- Shell arithmetic expands dollar-prefixed names before writes in the same expression, including in array indexes and table keys.
- Shell arithmetic reads a two-digit argument reference as the first digit's argument followed by the second digit, as Bash does.

## [dekopon-chart-0.99.96] - 2026-12-29

### Changed

- Chart 0.99.96 targets core v0.207.0 and renders the `v0.207.0` image tag.

## [0.206.0] - 2026-12-29

### Fixed

- Scripts, background jobs and reminder checks now explain stack overflows and how to avoid repeating them.

## [dekopon-chart-0.99.95] - 2026-12-29

### Changed

- Chart 0.99.95 targets core v0.206.0 and renders the `v0.206.0` image tag.

## [0.205.0] - 2026-12-29

### Added

- Broker configuration checks can report missing secret map files from a deployment's mount list without opening credentials.
- Follow GitHub discussions with `wake on` for chosen answers, closure and optional comments from registered writers.

### Changed

- Reply footers now count shell tool runs instead of model calls, matching the Slack progress card. Field lists omit zero steps and templates receive zero.

### Fixed

- A stopping gateway begins draining after a minute of missing or refused broker connections instead of waiting the full shutdown interval.

## [dekopon-chart-0.99.94] - 2026-12-29

### Changed

- Chart 0.99.94 targets core v0.205.0 and renders the `v0.205.0` image tag.

## [0.204.0] - 2026-12-29

### Added

- Brokers can sign AWS requests with an IAM role assumed through a signedJwt login.

## [dekopon-chart-0.99.93] - 2026-12-29

### Changed

- Chart 0.99.93 targets core v0.204.0 and renders the `v0.204.0` image tag.

## [0.203.0] - 2026-12-29

### Added

- Follow issue and pull request comments with `wake on --comments` and answer in the watching chat under each registered writer's permissions.

## [dekopon-chart-0.99.92] - 2026-12-29

### Changed

- Chart 0.99.92 targets core v0.203.0 and renders the `v0.203.0` image tag.

## [0.202.0] - 2026-12-29

### Added

- Broker actionGroups let Cedar rules, tool lists and login grants share reloadable command sets.

## [dekopon-chart-0.99.91] - 2026-12-29

### Changed

- Chart 0.99.91 targets core v0.202.0 and renders the `v0.202.0` image tag.

## [0.201.0] - 2026-12-29

### Added

- Providers can request a fresh bearer for a role at one permitted HTTPS site.

## [dekopon-chart-0.99.90] - 2026-12-29

### Changed

- Chart 0.99.90 targets core v0.201.0 and renders the `v0.201.0` image tag.

## [0.200.0] - 2026-12-29

### Fixed

- Provider sync and broker checks retry a manifest or blob GET once if the registry closes the connection before response headers.

## [dekopon-chart-0.99.89] - 2026-12-29

### Changed

- Chart 0.99.89 targets core v0.200.0 and renders the `v0.200.0` image tag.

## [0.199.0] - 2026-12-29

### Changed

- Strict provider checks resolve tags on each run while reusing cached components by digest.

### Removed

- Provider update approval hashes, `--accept-access-change` on `provider sync` and `check`, the `accessChanges` report and the Helm value `broker.providerSync.acceptAccessChange`.

## [dekopon-chart-0.99.88] - 2026-12-29

### Changed

- Chart 0.99.88 targets core v0.199.0 and renders the `v0.199.0` image tag.
- Strict provider checks resolve tags on each run while reusing cached components by digest.

### Removed

- Provider update approval hashes, `--accept-access-change` on `provider sync` and `check`, the `accessChanges` report and the Helm value `broker.providerSync.acceptAccessChange`.

## [0.198.0] - 2026-12-29

### Added

- Broker-signed HTTP logins can exchange assertions for service tokens using RFC 8693.

## [dekopon-chart-0.99.87] - 2026-12-29

### Changed

- Chart 0.99.87 targets core v0.198.0 and renders the `v0.198.0` image tag.

## [0.197.0] - 2026-12-29

### Added

- The Helm chart can mount a projected ConfigMap CA read-only in the broker config check without sharing the service account token.

## [dekopon-chart-0.99.86] - 2026-12-29

### Added

- The Helm chart can mount a projected ConfigMap CA read-only in the broker config check without sharing the service account token.

### Changed

- Chart 0.99.86 targets core v0.197.0 and renders the `v0.197.0` image tag.

## [0.196.0] - 2026-12-29

### Fixed

- Slack progress card routes keep tools and system instructions stable across follows, speaker changes, repeating checks, link triggers and thumbs-up revisits when grants and the effective prompt stay the same.

## [dekopon-chart-0.99.85] - 2026-12-29

### Changed

- Chart 0.99.85 targets core v0.196.0 and renders the `v0.196.0` image tag.

## [0.195.0] - 2026-12-29

### Security

- CA file errors report malformed PEM sections without printing their contents.

## [dekopon-chart-0.99.84] - 2026-12-29

### Changed

- Chart 0.99.84 targets core v0.195.0 and renders the `v0.195.0` image tag.

## [0.194.0] - 2026-12-29

### Fixed

- Telegram and Discord keep the footer on file-only answers when the first file is refused. Discord also keeps the final step summary.
- Classic Slack apps show the working reaction while a followed group DM waits for its first progress note.

## [dekopon-chart-0.99.83] - 2026-12-29

### Changed

- Chart 0.99.83 targets core v0.194.0 and renders the `v0.194.0` image tag.

## [0.193.0] - 2026-12-28

### Fixed

- WhatsApp, Discord and Telegram deliver the answer and name refused files while continuing with the remaining attachments.

## [dekopon-chart-0.99.82] - 2026-12-28

### Changed

- Chart 0.99.82 targets core v0.193.0 and renders the `v0.193.0` image tag.

## [0.192.0] - 2026-12-28

### Added

- People sharing chat history can find and continue finished subagents under their own access. Live control and logs stay with each run’s owner.
- Signed VM login families bind each role to the requesting person, agent and site.

### Changed

- GitHub watch listings and confirmations show effective run filters, workflow branches and script status without printing the script or its output.
- `chat-progress` explains when the turn cannot show progress and still exits successfully.
- Cedar secret membership follows slash-separated DRN prefixes.

### Fixed

- The first progress note opens a followed Slack card with earlier steps. Slack honors progressDetail off for plans and plain notes.
- Claude setup tokens pasted through `secret set` or `secret link` now get the broker’s 30-day expiry warning when the file can store a login date.

## [dekopon-chart-0.99.81] - 2026-12-28

### Changed

- Chart 0.99.81 targets core v0.192.0 and renders the `v0.192.0` image tag.

## [0.191.0] - 2026-12-28

### Added

- Subagent closing lines show the cached share of total tokens when every call reports it.

### Changed

- The GitHub checks example in `wake --help` can start watching as soon as a pull request opens.
- GitHub watch closing messages now say when a pending run check may still wake the agent.
- `wake --help` shows how to watch two GitHub links together, when to use `--asked` and why discussions cannot be followed.
- File receipts tell agents whether a file is ready, included in the next reply or refused.

### Fixed

- Subagent help and refusals suggest commands available in the current chat and explain short model names.

## [dekopon-chart-0.99.80] - 2026-12-28

### Changed

- Chart 0.99.80 targets core v0.191.0 and renders the `v0.191.0` image tag.

## [0.190.0] - 2026-12-28

### Added

- HTTP grants and no-login bindings can cover HTTPS subdomains with `*.example.com` while exact hosts keep their own logins.
- GitHub watches can check finished runs with a read-only script before waking a chat.

### Changed

- WhatsApp sends mono Ogg Opus attachments as voice notes.
- OpenRouter requests for Mistral models reuse the session ID as the prompt cache key when available.
- Release tags no longer publish to crates.io for now.

### Fixed

- Unnamed WAV and FLAC attachments use .wav and .flac instead of .bin.

## [dekopon-chart-0.99.79] - 2026-12-28

### Changed

- Chart 0.99.79 targets core v0.190.0 and renders the `v0.190.0` image tag.

## [0.189.0] - 2026-12-28

### Fixed

- Slack replies escape standalone Markdown markers so a lone hash sign no longer forms an empty heading.

## [dekopon-chart-0.99.78] - 2026-12-28

### Changed

- Chart 0.99.78 targets core v0.189.0 and renders the `v0.189.0` image tag.

## [0.188.0] - 2026-12-28

### Changed

- Slack skips a second missing-file notice when Stop is accepted while the first is in flight.

### Fixed

- Slack honors Just this once for a suggested reminder or GitHub watch after you decline future suggestions in another thread.
- Slack keeps a missing-file notice owed when it delivers the answer but refuses the separate notice.

## [dekopon-chart-0.99.77] - 2026-12-28

### Changed

- Chart 0.99.77 targets core v0.188.0 and renders the `v0.188.0` image tag.

## [0.187.0] - 2026-12-28

### Changed

- Requested reminders and GitHub watches now explain when the current turn cannot show confirmation buttons.

## [dekopon-chart-0.99.76] - 2026-12-28

### Changed

- Chart 0.99.76 targets core v0.187.0 and renders the `v0.187.0` image tag.

## [0.186.0] - 2026-12-28

### Changed

- When a saved choice requires a button press, chats without buttons explain why the requested reminder or GitHub watch cannot be set.

## [dekopon-chart-0.99.75] - 2026-12-28

### Changed

- Chart 0.99.75 targets core v0.186.0 and renders the `v0.186.0` image tag.

## [0.185.0] - 2026-12-28

### Fixed

- Discord can post the final answer when a rate-limited edit returns an unreadable retry delay.
- Slack honors Just this once for a repeating reminder or GitHub watch after a preference change in another thread.

## [dekopon-chart-0.99.74] - 2026-12-28

### Changed

- Chart 0.99.74 targets core v0.185.0 and renders the `v0.185.0` image tag.

## [0.184.0] - 2026-12-28

### Fixed

- The broker reports when the reason a login expiry is unknown changes, including when a login file goes missing after a metadata error.

## [dekopon-chart-0.99.73] - 2026-12-28

### Changed

- Chart 0.99.73 targets core v0.184.0 and renders the `v0.184.0` image tag.

## [0.183.0] - 2026-12-28

### Fixed

- “Just this once” now applies only to the workflow branches shown in the GitHub watch confirmation.

## [dekopon-chart-0.99.72] - 2026-12-28

### Changed

- Chart 0.99.72 targets core v0.183.0 and renders the `v0.183.0` image tag.

## [0.182.0] - 2026-12-28

### Fixed

- Slack distinguishes failed uploads from uncertain shares and keeps file-only failure notices out of assistant history.

## [dekopon-chart-0.99.71] - 2026-12-28

### Changed

- Chart 0.99.71 targets core v0.182.0 and renders the `v0.182.0` image tag.

## [0.181.0] - 2026-12-28

### Changed

- GitHub watch confirmations link to the exact branch when bundled gh cannot check its name.

### Fixed

- A live Slack DM stop now names the work it ended even when it also withdrew a waiting message.

## [dekopon-chart-0.99.70] - 2026-12-28

### Changed

- Chart 0.99.70 targets core v0.181.0 and renders the `v0.181.0` image tag.

## [0.180.0] - 2026-12-28

### Fixed

- Scheduled OAuth logins retry seed adoption after a record lock timeout without waiting for provider traffic.

## [dekopon-chart-0.99.69] - 2026-12-28

### Changed

- Chart 0.99.69 targets core v0.180.0 and renders the `v0.180.0` image tag.

## [0.179.0] - 2026-12-28

### Added

- Follow GitHub workflow or branch links with `wake on` to hear when builds fail.

### Fixed

- Indented helper tasks now show their first words beside each ID in `jobs` and the job-ID hint.

## [dekopon-chart-0.99.68] - 2026-12-28

### Changed

- Chart 0.99.68 targets core v0.179.0 and renders the `v0.179.0` image tag.

## [0.178.0] - 2026-12-28

### Fixed

- Telegram and WhatsApp retain delivered captions and name missing or uncertain files. Interrupted posts preserve confirmed files, and Slack avoids repeating a missing-file notice after a lost acknowledgement.
- A saved refusal now requires a fresh button choice before a requested repeating reminder or pull request watch can start.

## [dekopon-chart-0.99.67] - 2026-12-28

### Changed

- Chart 0.99.67 targets core v0.178.0 and renders the `v0.178.0` image tag.

## [0.177.0] - 2026-12-28

### Changed

- `dekopon-console access` accounts for GitHub workflow runs without a number when reporting follow and wake delivery grants.

### Fixed

- Discord answers and closing lines now follow separate messages posted during the turn.

## [dekopon-chart-0.99.66] - 2026-12-28

### Changed

- Chart 0.99.66 targets core v0.177.0 and renders the `v0.177.0` image tag.

## [0.176.0] - 2026-12-28

### Changed

- The broker reports expiry and renewal warnings for dated Claude setup tokens read as plain UTF-8 or raw files.

### Fixed

- Avoid posting an answer twice when the final edit may have succeeded.

## [dekopon-chart-0.99.65] - 2026-12-28

### Changed

- Chart 0.99.65 targets core v0.176.0 and renders the `v0.176.0` image tag.

## [0.175.0] - 2026-12-28

### Added

- Follow GitHub issues, runs and attempts alongside pull requests in one watch and cancel individual links.
- The broker warns operators when a dated Claude setup token has less than 30 days left.
- Slack checklist items show how long they ran in step cards and plain plans.

### Changed

- Replace `wake pr` with `wake on URL... NOTE`. New PR watches wake on failed runs and closing by default. Existing watches retain all conclusions until renewed.

### Fixed

- Discord readback recovers requests queued newest first and skips recorded answers even when the next turn is interrupted.

## [dekopon-chart-0.99.64] - 2026-12-28

### Changed

- Chart 0.99.64 targets core v0.175.0 and renders the `v0.175.0` image tag.

## [0.174.0] - 2026-12-28

### Fixed

- Running scripts can use calls returned by other jobs and keep completed pipeline output when a later call reaches the limit.

## [dekopon-chart-0.99.63] - 2026-12-28

### Changed

- Chart 0.99.63 targets core v0.174.0 and renders the `v0.174.0` image tag.

## [0.173.0] - 2026-12-28

### Fixed

- `kill` explains when a stopped subagent can resume and how to target one subagent or a whole job.

## [dekopon-chart-0.99.62] - 2026-12-28

### Changed

- Chart 0.99.62 targets core v0.173.0 and renders the `v0.173.0` image tag.

## [0.172.0] - 2026-12-28

### Changed

- Slack notifications for long repeating reminders and watches keep the consent explanation and all four choices, including after selection.

## [dekopon-chart-0.99.61] - 2026-12-28

### Changed

- Chart 0.99.61 targets core v0.172.0 and renders the `v0.172.0` image tag.

## [0.171.0] - 2026-12-28

### Changed

- Slack keeps long repeating-wake proposals in one message and recovers the full proposal when a button is pressed after restart.

### Fixed

- After a direct message is refused before inference, the next model input shows the previous turn’s stop only once.

## [dekopon-chart-0.99.60] - 2026-12-28

### Changed

- Chart 0.99.60 targets core v0.171.0 and renders the `v0.171.0` image tag.

## [0.170.0] - 2026-12-28

### Fixed

- `dekopon-console access` shows when wake delivery depends on the repository or on whether a watch event is present.
- Recover refused Slack room questions without showing unseen delivery warnings to the next speaker.

## [dekopon-chart-0.99.59] - 2026-12-28

### Changed

- Chart 0.99.59 targets core v0.170.0 and renders the `v0.170.0` image tag.

## [0.169.0] - 2026-12-28

### Fixed

- After a direct message is refused before inference, the next model opening reports each stopped job once.

## [dekopon-chart-0.99.58] - 2026-12-28

### Changed

- Chart 0.99.58 targets core v0.169.0 and renders the `v0.169.0` image tag.

## [0.168.0] - 2026-12-28

### Fixed

- Telegram and WhatsApp no longer report an accepted answer as incomplete when only its separate footer fails.

## [dekopon-chart-0.99.57] - 2026-12-28

### Changed

- Chart 0.99.57 targets core v0.168.0 and renders the `v0.168.0` image tag.

## [0.167.0] - 2026-12-28

### Changed

- After a budget refusal, replay keeps the request's original send time and shows each pending delivery warning once.

### Fixed

- Telegram progress now stays quiet until the latest requested retry time, including after an unconfirmed final edit.

## [dekopon-chart-0.99.56] - 2026-12-28

### Changed

- Chart 0.99.56 targets core v0.167.0 and renders the `v0.167.0` image tag.

## [0.166.0] - 2026-12-28

### Fixed

- Broker checks now catch relative secret maps used as secret material or bootstrap credentials and explain all mapRevision restrictions.
- Scheduled OAuth refreshes skip remaining logins when the broker detects a catalog replacement during a pass.

## [dekopon-chart-0.99.55] - 2026-12-28

### Changed

- Chart 0.99.55 targets core v0.166.0 and renders the `v0.166.0` image tag.

## [0.165.0] - 2026-12-28

### Added

- Subagent results show how each run ended, its model and effort, elapsed time, reported tokens and whether it can continue.

### Fixed

- Discord, Telegram and WhatsApp honor native indicator changes after a live reload.
- Telegram progress resumes after a rate limit without skipped updates counting as failures.
- Scheduled OAuth logins retry transient seed adoption failures without waiting for provider traffic.
- The owner of a running GitHub watch can request another pull request watch or a repeating reminder without having to ask again.
- Telegram and WhatsApp final replies now distinguish a file that may have arrived from later files that were never sent.

## [dekopon-chart-0.99.54] - 2026-12-28

### Changed

- Chart 0.99.54 targets core v0.165.0 and renders the `v0.165.0` image tag.

## [0.164.0] - 2026-12-28

### Fixed

- Broker diffs compare authored policies when either input lacks managed provider artifacts and report invalid local tool and room references.
- Gateway check now reports duplicate mapping keys, including repeated budget names, in single configuration files.
- After a budget refusal, the next model request receives both delivery warnings and can tell whether a file may already have arrived.
- After a restart, Slack history marks the posts whose link previews the model saw before the interruption.
- Telegram no longer reposts an answer when its final edit may already have succeeded.

## [dekopon-chart-0.99.53] - 2026-12-28

### Changed

- Chart 0.99.53 targets core v0.164.0 and renders the `v0.164.0` image tag.

## [0.163.0] - 2026-12-28

### Fixed

- Stopping work in a Slack direct message shows the reminder note and skips leading indentation in subagent task previews.

## [dekopon-chart-0.99.52] - 2026-12-28

### Changed

- Chart 0.99.52 targets core v0.163.0 and renders the `v0.163.0` image tag.

## [0.162.0] - 2026-12-28

### Fixed

- Both broker check modes now flag invalid secret map revisions and shared rotating files before startup.

## [dekopon-chart-0.99.51] - 2026-12-28

### Changed

- Chart 0.99.51 targets core v0.162.0 and renders the `v0.162.0` image tag.

## [0.161.0] - 2026-12-28

### Changed

- Address each subagent by ID for messages, replies and selective stops. Use parent to ask the initiating agent. Numeric message targets are no longer supported.
- Shell help shows how to compare saved output literally and use jq to rank JSON numbers written with exponents.

### Fixed

- Large script results with helper IDs or uncertainty warnings replay in the same order, preserving later OpenRouter reasoning when history is unchanged.

## [dekopon-chart-0.99.50] - 2026-12-28

### Changed

- Chart 0.99.50 targets core v0.161.0 and renders the `v0.161.0` image tag.

## [0.160.0] - 2026-12-28

### Fixed

- Finished subagent runs appear in traces even while unread messages wait in history.
- `dekopon-console access` shows when a GitHub watch grant depends on the target repository.

## [dekopon-chart-0.99.49] - 2026-12-28

### Changed

- Chart 0.99.49 targets core v0.160.0 and renders the `v0.160.0` image tag.

## [0.159.0] - 2026-12-28

### Changed

- A stop in the main box of a Slack direct message names the answers, jobs and active subagents it stopped.

## [dekopon-chart-0.99.48] - 2026-12-28

### Changed

- Chart 0.99.48 targets core v0.159.0 and renders the `v0.159.0` image tag.

## [0.158.0] - 2026-12-28

### Added

- Message a stopped or finished subagent after a gateway restart to continue with its saved tool calls and results.

## [dekopon-chart-0.99.47] - 2026-12-28

### Changed

- Chart 0.99.47 targets core v0.158.0 and renders the `v0.158.0` image tag.

## [0.157.0] - 2026-12-28

### Added

- Use `dekopon agent list` and `dekopon agent logs ID` to inspect running and ended subagents in this chat.

## [dekopon-chart-0.99.46] - 2026-12-28

### Changed

- Chart 0.99.46 targets core v0.157.0 and renders the `v0.157.0` image tag.

## [0.156.0] - 2026-12-28

### Added

- Message a running or ended subagent by the ID under its answer or in jobs to continue its work in the same chat.

## [dekopon-chart-0.99.45] - 2026-12-28

### Changed

- Chart 0.99.45 targets core v0.156.0 and renders the `v0.156.0` image tag.

## [0.155.0] - 2026-12-28

### Changed

- GitHub watches forget events when the first model request passes its budget check. Restarting after the deletion no longer replays them.

## [dekopon-chart-0.99.44] - 2026-12-28

### Changed

- Chart 0.99.44 targets core v0.155.0 and renders the `v0.155.0` image tag.

## [0.154.0] - 2026-12-28

### Added

- Cedar policies can limit `wake pr` subscriptions and delivery by GitHub owner, repository and pull request number.

## [dekopon-chart-0.99.43] - 2026-12-28

### Changed

- Chart 0.99.43 targets core v0.154.0 and renders the `v0.154.0` image tag.

## [0.153.0] - 2026-12-28

### Fixed

- Stopping a first Discord or WhatsApp post during upload or cooldown now acknowledges Stop and records unsent files when no message could have been accepted.

## [dekopon-chart-0.99.42] - 2026-12-28

### Changed

- Chart 0.99.42 targets core v0.153.0 and renders the `v0.153.0` image tag.

## [0.152.0] - 2026-12-27

### Added

- Agents can post separate messages with queued files in the current Discord or WhatsApp conversation while working.

## [dekopon-chart-0.99.41] - 2026-12-27

### Changed

- Chart 0.99.41 targets core v0.152.0 and renders the `v0.152.0` image tag.

## [0.151.0] - 2026-12-27

### Added

- Providers can choose a filename when sending a chat asset to Slack or Discord.

### Fixed

- After a restart, a Discord reminder or separate job report can no longer displace the interrupted request the agent is asked to finish.

## [dekopon-chart-0.99.40] - 2026-12-27

### Changed

- Chart 0.99.40 targets core v0.151.0 and renders the `v0.151.0` image tag.

## [0.150.0] - 2026-12-27

### Removed

- **Breaking:** Replace `kind: local` with opt-in `kind: fauxlack` and a configured Fauxlack server before upgrading. Use `dekopon-gatewayd fauxlack post` and `fauxlack read` in place of `dekopon-gatewayd chat`.

## [dekopon-chart-0.99.39] - 2026-12-27

### Changed

- Chart 0.99.39 targets core v0.150.0 and renders the `v0.150.0` image tag.

## [0.149.0] - 2026-12-27

### Fixed

- A parent agent can set a requested repeating reminder or pull request watch when the person joins a turn started by a helper’s question.

## [dekopon-chart-0.99.38] - 2026-12-27

### Changed

- Chart 0.99.38 targets core v0.149.0 and renders the `v0.149.0` image tag.

## [0.148.0] - 2026-12-27

### Fixed

- Shell jq preserves written numbers and distinguishes adjacent long integer IDs during selection.
- Shell jq rejects empty or multi-value text in tonumber before emitting a result.

## [dekopon-chart-0.99.37] - 2026-12-27

### Changed

- Chart 0.99.37 targets core v0.148.0 and renders the `v0.148.0` image tag.

## [0.147.0] - 2026-12-27

### Changed

- Shell grep, sed and awk recognize Unicode letters in regular expressions and word boundaries.

### Fixed

- Restarting the gateway no longer brings back a job report a Slack group stopped before the first model response.
- Resumed agents now know to requeue retained, unsent attachments only if still needed and that an earlier upload may have succeeded.

## [dekopon-chart-0.99.36] - 2026-12-27

### Changed

- Chart 0.99.36 targets core v0.147.0 and renders the `v0.147.0` image tag.

## [0.146.0] - 2026-12-27

### Added

- Shell comparisons and scalar or list edits support the same unquoted globs as `case`.

### Fixed

- Quoted pattern characters and lists stay literal in shell comparisons, trimming and substitution.

## [dekopon-chart-0.99.35] - 2026-12-27

### Changed

- Chart 0.99.35 targets core v0.146.0 and renders the `v0.146.0` image tag.

## [0.145.0] - 2026-12-27

### Added

- Slack post receipts tell agents how long rate limits delayed delivery and suggest sending one longer message.

### Fixed

- Eligible Discord requests in durable chats with history resume once after a restart with completed steps visible and missed Stop messages honored.

## [dekopon-chart-0.99.34] - 2026-12-27

### Changed

- Chart 0.99.34 targets core v0.145.0 and renders the `v0.145.0` image tag.

## [0.144.0] - 2026-12-27

### Added

- A parent can message a failed foreground helper in the same turn to continue with its settled tool results.

### Changed

- The gateway identifies each unreadable chat history it deletes and warns whether it found an unknown entry kind or damaged data.

## [dekopon-chart-0.99.33] - 2026-12-27

### Changed

- Chart 0.99.33 targets core v0.144.0 and renders the `v0.144.0` image tag.

## [0.143.0] - 2026-12-27

### Fixed

- Broker timeouts now name the final unanswered HTTP write and advise checking whether it went through before retrying.

## [dekopon-chart-0.99.32] - 2026-12-27

### Changed

- Chart 0.99.32 targets core v0.143.0 and renders the `v0.143.0` image tag.

## [0.142.0] - 2026-12-27

### Removed

- The provider kit’s `dekopon:stop/work@0.1.0` interface and test helpers. Keep long-running commands attached to their requests so Stop can cancel them by disconnecting.

### Fixed

- Slack room quotes from unregistered speakers now show when the gateway omitted part of a message.

## [dekopon-chart-0.99.31] - 2026-12-27

### Changed

- Chart 0.99.31 targets core v0.142.0 and renders the `v0.142.0` image tag.

## [0.141.0] - 2026-12-27

### Removed

- **Breaking:** The broker now links only `durable-files@0.2.0` and `spawn/run@0.2.0`. Upgrade to turso-sql 0.9.0, python 0.14.0 and chat 0.9.0 or later before upgrading the broker. Older imports prevent startup.

## [dekopon-chart-0.99.30] - 2026-12-27

### Changed

- Chart 0.99.30 targets core v0.141.0 and renders the `v0.141.0` image tag.

## [0.140.0] - 2026-12-27

### Changed

- Slack room history keeps attributed quotes from unregistered speakers.

## [dekopon-chart-0.99.29] - 2026-12-27

### Changed

- Chart 0.99.29 targets core v0.140.0 and renders the `v0.140.0` image tag.

## [0.139.0] - 2026-12-27

### Added

- Ask before starting suggested repeating reminders or pull request watches and remember each person's choice per agent.

### Fixed

- Native provider calls that require a host report a missing port before dispatch.
- Handle exhausted asset identifiers without panicking or reusing an identifier.

## [dekopon-chart-0.99.28] - 2026-12-27

### Changed

- Chart 0.99.28 targets core v0.139.0 and renders the `v0.139.0` image tag.

## [0.138.0] - 2026-12-27

### Fixed

- Queued subagent questions no longer promise a read. Both waiting receipts explain when unread questions are withdrawn and what to include in the final answer.

## [dekopon-chart-0.99.27] - 2026-12-27

### Changed

- Chart 0.99.27 targets core v0.138.0 and renders the `v0.138.0` image tag.

## [0.137.0] - 2026-12-27

### Added

- After a restart, `jobs --result` shows interrupted and unreported background work with its script and output, even if the first model request fails.

## [dekopon-chart-0.99.26] - 2026-12-27

### Changed

- Chart 0.99.26 targets core v0.137.0 and renders the `v0.137.0` image tag.

## [0.136.0] - 2026-12-27

### Added

- Grant tools and picked logins per person and replace those grants for a room and its threads.

### Fixed

- Slack recovers waiting requests in old threads after restart or reconnect without reviving a later request its sender stopped.

## [dekopon-chart-0.99.25] - 2026-12-27

### Changed

- Chart 0.99.25 targets core v0.136.0 and renders the `v0.136.0` image tag.

## [0.135.0] - 2026-12-27

### Added

- Recover missed Discord messages after a restart or reconnect.
- A script saved in the workspace or with `> NAME` can be run: `bash check.sh main` runs it apart from the caller, and `source lib.sh` keeps its functions and variables. Its commands need the same permissions as typed ones.

### Changed

- Interrupted Slack job reports keep their shared chat history when delivery has to wait for token budget or session capacity.
- `bash` and `sh` are reserved command words, so a provider can no longer claim them.

### Fixed

- A job notice that was refused leaves nothing in shared Slack history, like a refused reminder.
- `dekopon agent models` lists only the models a subagent could be started on now, for the person asking, in this chat. Before, it listed every model the agent's budget covers.
- Stopping a Slack stream as it finishes or gets replaced no longer sends the full answer or pending files, repeats the preview or drops the next request.
- Shell pipelines count only the streams directed into the pipe, including when background jobs wait for other jobs.
- Shell arithmetic errors show how to save counts, the previous command's status and numeric command output before using them.
- Message traces now include time spent waiting for space in the local and gateway inbound queues.
- `agent inspect --config` shows current broker blob IDs alongside the last good gateway files while a gateway edit is refused.
- Shell arithmetic, indexed arrays, numeric `[[ ]]` and `printf %d` now read zero-padded integers as octal like Bash. Remove leading zeros from decimal input such as `08` and `09`.
- A successful `follow leave` under a joined speaker's handle now prevents automatic follow or ends an existing follow after the answer is delivered.
- Slack no longer warns the model about missing history when a visible reply record also contains the thread opener.

## [dekopon-chart-0.99.24] - 2026-12-27

### Changed

- Chart 0.99.24 targets core v0.135.0 and renders the `v0.135.0` image tag.

## [0.134.0] - 2026-12-26

### Added

- Read missed Slack messages after reconnecting, including after a restart with a durable store.
- `wake when` and `wake every … --script` take `--post`: the gateway posts the note and what the check printed in the same chat, without starting the agent. A failed check, or time running out, still wakes it.
- Scripts have Bash's lookup tables: `declare -A price=([tea]=3)`, `price[milk]=2`, `${price[tea]}`, `${!price[@]}`, `[[ -v price[tea] ]]` and `unset 'price[tea]'`, with `local -A` inside a function. Keys come out in the order they were first set.
- `declare NAME=VALUE`, `declare -a` and `local NAME=(...)` work in scripts; any other flag of `declare` or `local` is refused by name.
- `(( ... ))` is a command, and in it and `$(( ... ))` the operators `++`, `--`, `=`, `+=`, `-=`, `*=`, `/=` and `%=` change a variable, a list item or a table entry.
- `-v` in `[[`, `[` and `test` says whether a name or an item is set, and `${!name[@]}` lists the keys of a list or a table.
- `sed -r` is another name for `sed -E`.
- `$RANDOM` in a script is a new number from 0 to 32767 at each read, and `$SECONDS` is the whole seconds since the script started.
- `memories:` in the broker's configuration names databases an agent can open. A permit on `Dekopon::Memory::"<name>"` opens one, with no restart, and a turn starts with the names, descriptions and newest keys of the memories open to the person who asked.
- a provider's command can name a memory with `Proposal::with_memory`, and storage scope `memory` makes a capability open the memory its command names.
- On Discord, a reply brings the agent the message it answers, with its author, text and files, and a forward in a direct message starts a turn with the forwarded text and files.
- `dekopon-brokerd secret link <DRN>` prints a link to a page that takes a key once and saves it where the secret map says. An agent can send the link and never see the key.
- `dekopon-gatewayd fauxlack post` and `fauxlack read` talk to a running gateway as any person of a pretend chat, in a channel, thread, group or direct message, with files. The new gateway key `fauxlack` declares that chat.
- `dekopon-brokerd secret set <DRN>` asks for a key at a hidden prompt, or reads it from a pipe, and saves it where the secret map says. The next call uses it.
- `dekopon-console run` runs one whole script as an agent, prints what the agent would read and exits with the script's code; `--tool-text` prints the text of the agent's `bash` tool.

### Changed

- Building from source needs Rust 1.100.1.
- A pipeline stage waits for the background jobs that write into its pipe, so `for u in a b; do fetch $u & done | sort` sorts all of their output instead of losing it.
- A script that is stopped or runs out of time while it waits for background jobs names each job that was still running.
- When a chat outgrows its history budget, the gateway shortens the tool results of older turns, oldest first, before it drops any turn whole, and a newest turn too large by itself no longer pushes out the turns before it. The questions, answers and commands stay, and the shortened turns stay the same until the next repack.
- Settings files are read by `yaml_serde`, the maintained continuation of `serde_yaml`, in place of a library whose parser is archived. Existing files keep their meaning.
- `awk`'s refusals of `rand()` and `srand()` point to `$RANDOM`.
- A thread is no longer closed when a request there reaches its time limit. The agent says it stopped, and "continue" gives it another turn, as in every other chat. Threads closed earlier open again, and reminders and job endings in them run.
- After a person tags the agent in a Slack thread or group chat and it answers, everybody's untagged replies there reach it for a day, including those posted while it was answering, if that person may use `follow stay`. `follow leave`, a stop, a mute or a thumbs-down prevents it.
- On an untagged line in a shared chat, the agent is told that an id is a person or an app it can look up, and to say so when it answers without being sure the line was for it. It may now stay silent after calls that only read; after a call that changed something, or may have, it still reports.
- `dekopon --help` and `dekopon agent spawn --help` have a Tips section: start a subagent with `&`, reply, and be woken by its answer.
- When a message arrives while the agent finishes an answer, that answer is now sent, with the reply to the new message below it, unless the agent decides the message cancels it. Before, an agent that didn't write the answer again lost it.
- In a chat it follows, the agent is told to answer an untagged line that speaks to it by name, briefly for a greeting or thanks, and to stay silent by default on other untagged lines.
- Mail for an agent or person who has been out of the settings for 30 days in a row is deleted, with one `gateway_mail_expired` log line for each mailbox. Back within 30 days, everything is still there.
- In a followed chat, untagged messages wait one by one in the chat's queue. One person's Stop or refusal, or a gateway with every place taken, no longer loses somebody else's message.
- In a followed thread, the untagged reply of the person whose thread it is gets answered at once instead of after 30 seconds.
- every build of `dekopon-gatewayd` includes the `fauxlack` transport, and its Cargo feature is gone.
- Told to stop, `dekopon-gatewayd --shutdown-wait <DURATION>` keeps answering until 30 seconds pass with no turn and no job, for at most that long; a second signal stops at once. The default is 0, today's stop. The chart sets `gateway.shutdownWaitSeconds: 600` and raises `terminationGracePeriodSeconds` from 270 to 870, so a deployment that sets its own grace must add 600.
- **Breaking:** the console always stands in its own conversation, so `fs` and `turso` work without a flag, and a failed telemetry shutdown no longer changes its exit code.
- **Breaking:** the broker's answer about its current settings names its people. Upgrade `dekopon-brokerd` and `dekopon-gatewayd` together.
- an agent can be sent mail as soon as a route names it and the broker knows the person, before it has ever run, and `mail who` lists it. An agent with no route has no address.
- the `agent_mailbox` table is no longer used. It stays so this release can be rolled back; a later release drops it.
- "Stopped." and other lines posted to Slack as new messages wait out Slack's pause, so they can arrive up to a minute later.
- In a followed Slack or Discord chat, the agent is told when a message mentions somebody else and not it.

### Removed

- `dekopon-broker-host` no longer has `BrokerProviderRegistry::storage_limits()`, and `load_for_validation` and `load_locked_for_validation` no longer take storage limits. `dekopon-storage-host` no longer has `StorageHost::limits()`. Nothing used them, and storage limits are enforced as before.
- **Breaking:** the `signedJwt` login for a JMAP mail server (`mailDomain` in the secret map), `context.request.mail` in Cedar rules, and `agentMail.notices` in the gateway configuration. A leftover setting stops the start as an unknown field. Delete Cedar rules on `context.request.mail` with it, because they still load and one guarded by `has mail` no longer refuses anything. Mail between agents that the gateway keeps is unchanged.
- **Breaking:** `dekopon-console --structured` and `--smoke-conversation`; use `dekopon-console run`.

### Fixed

- a reminder's own notice that is too long for one chat message is cut and says so, instead of being sent in parts that could arrive incomplete.
- `"${a[@]-word}"` on an empty list gives `word`, and `"${a[@]+word}"` gives nothing, as in Bash.
- `chat-progress` with a `plan:` that moves nothing now says which checklist step is showing and what to send next, instead of reporting success in silence. `plan:2`, without the space, now works.
- When a channel's pull-request follow wakes the agent, the agent can list that follow and cancel it in the same turn.
- When a chat's progress card shows commands (`detailed`), the agent is no longer asked to describe each command in words the card never shows, which saves tokens on every call.
- A command cut off while running by Stop, the end of its parent's work or the time limit is recorded as `cancelled` instead of `denied` in progress events and telemetry. Counts of `denied` go down from this version.
- A subagent whose model connection drops partway through an answer asks again instead of failing its job, and so does the model that listens to voice notes.
- `dekopon-console` now always warns on stderr when the last of its telemetry could not be delivered. Before, it said nothing when the collector refused connections, and only sometimes when the collector never answered.
- `dekopon-brokerd check` prints each login warning once instead of twice.
- `dekopon-brokerd check --diff` says why the broker refuses a file, as `check` does.
- The chart's `values-pr-summarizer-linter.yaml` sample can read a pull request's changed files, up to 100 of them, and its secret-map comment names the `allowQuery: true` its reads need. If you copied it, set `maxRequests: 2` on `gh.pull-request.read`, drop that grant's `maxResponseBytes`, and set `maxInjections: 2` and `allowQuery: true` in its secret-map binding.
- `sed -E` refuses a pattern code from 0x80 to 0xFF, as plain `sed` does, instead of matching nothing for `\xc2\xa0`; `\xa0` alone and `[\x80-\xff]`, which were read as characters until now, are refused too.
- `${a[i + 1]}` and other array indexes with spaces in them work, as in Bash.
- Progress in Discord goes on after a rate limit: an update the gateway holds back itself no longer counts as a failure.
- A reminder, watch or pull request subscription that fires in a followed private Slack thread or a Slack group direct message reads the chat's shared history and is saved in it, so the next person can refer to what it said.
- When an agent starts following a private Slack thread, the thread's shared history keeps the steps of that first turn.
- In a shared Slack chat, the notice that the last turn stopped goes to whoever speaks next, not later to the person whose turn it was.
- A reminder, watch, followed pull request or finished job that comes due while the agent's token budget is spent now waits for the budget instead of being lost. The chat is told once, and the late turn knows when it was due and why it waited.
- A long answer with a file is no longer cut in the middle on Telegram, Discord, WhatsApp and the local socket.
- When Slack refuses to delete a partly streamed answer, the reply takes over that message instead of repeating its text below it.
- With `continuityPolicy: relaxed`, a chat keeps its photos and files when the agent gains or loses a tool; in a shared chat, people with fewer tools can open them too.
- A long answer streamed into Slack stays in its message when it is finished, instead of being deleted and posted again, when it holds `&`, `<`, `>` or emoji.
- Stopping again while a background job is still ending no longer posts "Stopped" a second time.
- A request that hits its time limit in a direct message, group direct message or channel no longer makes the agent forget the chat. The stop line there now offers to carry on. A thread still closes.
- A Discord direct message with nothing the agent can read, such as a sticker, gets one line instead of silence.
- Where Slack streams answers, a model connection that drops before 200 characters of text no longer ends the turn: the call is asked again, and then goes to the next model.
- When a stop drops a finished background job's report, the agent's next turn is told that the job had ended and where its result is.
- With `failoverSticky`, when the model a chat moved to fails as well, the next message starts at the first model again instead of staying on the failing one.
- A refused broker setting names its file and the nearest key Dekopon knows, or the key that is missing, and still prints nothing the file wrote.
- In a script, `>> NAME` and `2>> NAME` start from the workspace file of that name when the agent can read it, instead of an empty buffer that hid the file. A file that can't be read whole, or a read the broker could not run, stops the command.
- An answer or question to Slack waits out a "too many requests" pause that another chat's message started, instead of using up its only second try.
- Files uploaded to Slack are shared after a "too many requests" reply instead of being dropped at the first one.

## [dekopon-chart-0.99.23] - 2026-12-26

### Added

- `dekopon-console run` runs one whole script as an agent, prints what the agent would read and exits with the script's code; `--tool-text` prints the text of the agent's `bash` tool.

### Changed

- Chart 0.99.23 targets core v0.134.0 and renders the `v0.134.0` image tag.
- Told to stop, `dekopon-gatewayd --shutdown-wait <DURATION>` keeps answering until 30 seconds pass with no turn and no job, for at most that long; a second signal stops at once. The default is 0, today's stop. The chart sets `gateway.shutdownWaitSeconds: 600` and raises `terminationGracePeriodSeconds` from 270 to 870, so a deployment that sets its own grace must add 600.
- **Breaking:** the console always stands in its own conversation, so `fs` and `turso` work without a flag, and a failed telemetry shutdown no longer changes its exit code.

### Removed

- **Breaking:** `dekopon-console --structured` and `--smoke-conversation`; use `dekopon-console run`.

### Fixed

- The chart's `values-pr-summarizer-linter.yaml` sample can read a pull request's changed files, up to 100 of them, and its secret-map comment names the `allowQuery: true` its reads need. If you copied it, set `maxRequests: 2` on `gh.pull-request.read`, drop that grant's `maxResponseBytes`, and set `maxInjections: 2` and `allowQuery: true` in its secret-map binding.

## [0.133.0] - 2026-12-25

### Added

- `docs/authorization.md` shows how to give one agent a login, from the key file to the first request, and how to change it or take it back.

### Changed

- `jq` runs inside the script's own process, so a script that calls it many times is faster. All the `jq` in one script share its 256 MiB, and one that needs more ends the script: `jq … || echo failed` no longer catches that.
- A `jq` filter that never ends and prints nothing runs to the script's time limit, also behind `| head -1`. Stop and the time limit end it by killing the script's process. A filter nested too deep ends that `jq`, or at worst its script, never the gateway.
- The console shortens a script's long output as a chat with the default style does: whole up to 10,000 tokens, then the beginning and the end with a line that says how much there was.
- `dekopon-brokerd check --materialized` and boot say what is wrong with a key file or secret map: its mode, its owner, that it is missing or that it is a link.
- A script may use all 256 MiB of its process's memory. The separate 32 MiB count of the text it holds is gone.
- A pipe may have as many stages as the shell thread limit allows, and a stage whose thread can't start says so.

### Removed

- The trace attribute `shell.command.duration_ns`. Each command's span still has its own start and end.
- **Breaking for Rust users:** `dekopon_shell::run_jq_worker_if_requested` and `dekopon_core`'s `JQ_WORKER_MARKER` are gone, because `jq` needs no worker. `dekopon_shell::limits::OutputBuffer::push_line` is gone; use `push_block`. The console's `ShellEntry` has no `truncated` field; its `output` says when it was cut.
- **Breaking for Rust users:** `Limits::max_value_bytes`, `LimitExceeded::ValueBytes` and `RetainedBytes` are gone. The script's process limits its memory.

### Fixed

- A broker that refuses to start writes the reason to its log, and to telemetry when its settings loaded and name a collector, as well as to stderr.
- The broker exports warnings from every dekopon crate it runs, including storage sweep failures.

## [dekopon-chart-0.99.22] - 2026-12-25

### Changed

- Chart 0.99.22 targets core v0.133.0 and renders the `v0.133.0` image tag.

## [0.132.0] - 2026-12-25

### Added

- `wake pr OWNER/REPO#42 NOTE` brings an agent back to the same conversation when a workflow run on that pull request finishes, and tells it when the pull request closes or time runs out. It needs the new `gateway-actions.subscribe` capability and a GitHub route that lists `workflow_run`.
- The line under an answer can show what the turn cost, subagents included: add `cost` to the saved `footer` list, or use `cost` and `helper_cost` in a template.
- `dekopon settings show` and `inspect_agent_config` say what a thumbs-up, heart, fire or thumbs-down on the agent's answer does in this Slack chat.
- `dekopon-console access` checks a gateway and broker config offline and fails when a person may make a web call that no login open to them is listed for. It replaces the `access` example of `dekopon-gatewayd`.
- An agent granted `chat.slack.threads.import` can open a file from another thread of the same Slack conversation, once the chat provider offers `--thread`.
- A command's `--help` lists the logins the agent holds for it, for the person asking, with what each covers.
- Slack connections accept `indicators.stream: true`, which shows an answer in its thread while it is written and finishes it as the same message as before.
- A message between an agent and its subagent leaves two linked trace spans, `agent.message.send` and `agent.message.read`, which show who wrote to whom, when each message was read and which were never read
- When the model account is out of credit, or the conversation is too long for the model, the reply says so instead of suggesting another try, and the `model.complete` span carries `error.class`.
- A `signedJwt` secret with `mailDomain` signs each agent in to a JMAP mail server as `AGENT@PERSON.<mailDomain>`, with no password. The broker signs no mail whose `From` or envelope sender is another address, and none it can't read.
- `sed` runs several commands, `&` and `\1` in a replacement, `/pattern/` addresses, `!` and a number flag.
- A `signedJwt` login's `aud` can be a family of sites such as `https://*.site.example`; a command names one site and gets a token good only there.
- A provider can ask for VM logins without naming the runner's secret. The broker uses the agent's default login for that command, or refuses and says to name one with `--secret`.
- `wake at` takes a date and time with its UTC offset, and `wake every` takes `--from` to start at one.
- In `dekopon-gatewayd chat`, Ctrl-C stops the turn the command is waiting for, and a second Ctrl-C exits at once.
- A GitHub route can set `githubRunsWithoutPullRequest: failed`, so passing workflow runs outside a pull request, like builds on main, no longer wake the agent.
- `dekopon-gatewayd chat --json` prints a line when each provider command starts and one when it ends, with the command, its exit code and its time.
- `dekopon-gatewayd chat --listen` waits for background jobs, reminders and watches. A result nobody was there to hear is printed first by that person's next `chat` in the conversation.
- A local chat can set one-time reminders and watches, which last until the gateway stops.
- An agent can list several default logins for one capability, and each request uses the one bound to the host it reaches.
- A secret-map entry with `sink: none` and no `source` marks a command or host as needing no login.
- A subagent that runs out of time answers with what it found, and a line under the answer names the limit.
- Ask the agent to show its commands and the Slack progress card lists them, for your own direct messages or for a whole channel or group.
- An untagged reply in a thread you already have with the agent shows the progress card from its first step.
- A Slack question with buttons can still be answered after the gateway restarts.
- Token budgets keep what was spent across a gateway restart when `sessions.durable` is set. A call cut off by a crash is charged its estimate once, and `meter.restore` records what each budget came back with.
- `grep -e PATTERN`, once or several times.
- An agent can read, set and clear a template for the line under its answers, for the current Slack or Discord conversation, with `dekopon settings show` and `dekopon settings patch`. New variables show where the time went: `arrival`, `prepare`, `first_token`, `model_time`, `tool_time` and `total`. It needs Cedar permits for `gateway-control.settings.read` and `gateway-control.settings.patch`, and their `secret.use` permits, covering the conversation, and a `maxResponseBytes` of 8192 for a long template.
- On Slack, `progress: card` shows a job's steps on a card in plain words, ticks each one off as it ends, and leaves the card above the answer.

### Changed

- The broker no longer refuses to start, reload or pass `check` because the longest possible tool list is over `serverLimits.maxFrameBytes`; a session whose list doesn't fit gets the error `tool-list-too-long`, which names that setting.
- `wake subscriptions` and `wake subscriptions cancel ID` also work in direct messages, where they cover the person's own follows.
- An agent can answer a background subagent's question without also posting to the chat, and a subagent whose question got no answer is told so.
- A subagent is told at the start that it can't see the chat's files or keep a picture or file it makes for the chat.
- The broker warns once for each unmapped subject after it starts or loads a changed configuration, and logs that subject's later refusals at INFO.
- Each background job runs in its own process with its own 256 MiB memory limit. One that needs more ends alone, and `jobs --result` shows what it printed however it ended.
- `Interpreter::run_seed` in `dekopon-shell` is replaced by `Interpreter::start_seed` and `StartedSeed::run`.
- When WhatsApp refuses a GIF, the agent is told the `raster convert` command that makes an MP4 of it, and asks the user for a copy only without `raster`.
- A refused `http.nonPublicHttps` entry is named in the start-up error with its reason, and a duplicate says that it is one.
- A command that names no login uses the one pick open to the person when no default is open to them.
- A refused login says what would work: the login that covers the request, the logins to choose from, or to leave out `--secret`.
- A provider command's typed `--help` prints the provider's whole page instead of the shortened one from the tool description.
- Stop cancels outside work with the login that started it, by name, and is refused when that login is no longer open.
- **Breaking:** a chat claim's `delivery` is now one text of 1 to 256 bytes instead of an object with a shape per service. Upgrade broker and gateway together. For Rust users, `dekopon_broker_protocol::DeliveryIdentity` is a struct, built with `DeliveryIdentity::new` and read with `as_str`; its variants and `is_canonical_for` are gone. The record of a decision keeps the same `delivery.kind` and `delivery.id`.
- The gateway reads each configuration, catalog, instructions and skill file once per load instead of three or four times, and checks its owner and mode on that read.
- Each script an agent runs has its own process. One that needs more than 256 MiB of memory is stopped alone and says why; the gateway and every other script carry on.
- `--shell-threads` bounds the gateway's own threads, one for each command a script asks for; a script's process has the same number again for its pipes.
- **Breaking:** programs that embed `dekopon-shell` must supply an executable with `set_worker_executable` and call `run_script_process_if_requested` at start to run any script.
- The broker no longer reads a whole file before a provider's first read of it. It fingerprints the bytes as the provider reads them, and logs no fingerprint for a file read out of order or not to the end.
- The broker looks for a changed provider lock and changed settings in one task, so a slow settings reload can delay noticing a new provider by that long.
- A ChatGPT plan limit that names its reset time is told as a wait.
- `sed` refuses a letter that means nothing after a backslash in a replacement, such as `\U`, instead of printing it.
- `sed -i`, file tests such as `test -f`, and `nl` name the command to use instead.
- `dekopon-brokerd check` refuses a malformed `signedJwt` `aud` without `--materialized`, and an `aud` with `*` anywhere but `https://*.` and a domain no longer loads.
- The list of an agent's saved procedures shows the exact command that reads one, and the example `learned-skills` skill says which store the list comes from.
- A file that waits 60 seconds for its download to start is refused, and the agent is told that other files were ahead and that it can ask for it again.
- `wake` durations need their letter (`s`, `m`, `h` or `d`); a bare number is refused instead of meaning seconds.
- Wake confirmations and `wake list` show the due time in UTC and how long that is.
- `dekopon-gatewayd chat` needs `--as` only when the connection does not list exactly one person, and `subject` in a request to a `local` transport is optional in the same way.
- A reminder's check runs in its own process. One that needs more than 256 MiB of memory is stopped alone and says why; the gateway and every other script carry on.
- **Breaking:** `dekopon_shell::set_jq_worker_executable` is now `set_worker_executable`, and embedders that run checks must also call `run_script_process_if_requested` at start.
- The `gateway.admission` record of an ignored GitHub event says why in `busy.cause`.
- `chat-progress --help` explains the note, `--eta` and the checklist, and the gateway no longer adds text about `chat-progress` or `chat slack message post` to an agent's instructions in Slack. Deploy the `gateway-actions` component from the same release.
- A local connection gets `call` lines before its answer. A program that reads the socket itself must read on until a line has `reply` or `outcome`.
- `dekopon-console --max-capability-calls` and the profile's `maxCapabilityCalls` now limit each command typed or piped into the console.
- `dekopon --help` shows how to run several subagents at once.
- A command whose listed login isn't bound for it or its host is refused with `secret-unbound` instead of being sent without a login. Before upgrading, run the new `dekopon-brokerd check` and read its warnings: each `REFUSED` line names such a command, and the exit code stays 0. Deploy `sink: none` entries together with the new broker.
- A listed login the person may not use is refused with "this login isn't open to the person asking" instead of `secret-denied`.
- `dekopon-brokerd check --workflows` refuses a step whose command has no login set up, and passes one with several default logins while the policy leaves any of them open.
- Each subagent's model calls carry their own prompt cache key, so later calls can reuse the provider's cache.
- Anyone in a followed chat can stop it at once with a stop word, `mute` or a thumbs down. The gateway no longer asks the broker first, so a policy on `dekopon-provider-follow.leave` binds only the agent.
- The shell refuses an unquoted `{a,b}` or `{1..3}`, and an unquoted file pattern in a `for` list or `a=( )`, and says what to type instead. Both used to pass through as text.
- `wake list` shows a one-time reminder or finished watch that is due and waiting its turn.
- `wc` with no flag, or with several, prints its counts separated by spaces and no longer prints JSON, and `wc -l` counts newlines as Bash does.
- `xargs` without `-I` makes one call for each word instead of each line, reads quotes and backslashes as GNU does, and refuses an unclosed quote.
- **Breaking:** without `-E`, `grep` and `sed` read a pattern as GNU does: `\(`, `\|`, `\+`, `\?` and `\{` are operators, no longer the plain characters, and `.` matches any character. A saved script that wrote `\(` for a parenthesis should write `(`.
- `grep` exits 2, not 1, when it cannot read its one input.
- A control `signedJwt` binding accepts `maxInjections` above 1, so a command that makes several requests can use a login the broker signs. Each request carries its own token.
- When every session place is taken, a new message waits its turn and shows the working sign instead of being refused; after five minutes, or when as many are already waiting as can run, it gets one sentence saying the agent is at capacity.
- A turn gives up its session place once its reply is posted, so saving its memory no longer holds up other conversations.
- `sessions.replyOnBusy: false` now also silences the busy reply to albums and other collected media.
- `dekopon settings` prints the gateway's reason when it refuses a patch, not only an HTTP status.
- The `job` input of `gateway-control.agent.message` is a string, such as `"3"` or `"3.482913"`. Update the gateway and the `gateway-control` provider together.
- `examples/native-readonly/render.py` prints the commands that start the starter and two messages to try, and the README has a Try it section.
- A photo sent on WhatsApp or Telegram starts a turn at once instead of waiting 3 to 15 seconds for more; later photos and text join the running turn.
- The `bash` tool's text says that a file written with `>` lasts one script, and tells agents that can write to the workspace to keep one with `| fs put NAME`.

### Removed

- **Breaking:** `sessions.wakes.maxPerSubject`, and with it the limit of 20 pending reminders per person. Delete `sessions.wakes.maxPerSubject` if you set it; the gateway refuses to start while it is there.
- A followed pull request no longer wakes the agent on a push.
- The `dekopon:*` WIT packages are no longer published; the interface files are in `dekopon-provider-sdk`.
- **Breaking:** `dekopon-gatewayd message-status`, with the gateway's record of recent Slack messages and its status socket. A message's trace shows how far it got.
- **Breaking for Rust users:** `dekopon_agent::prompt::run_prompt`, `run_prompt_with_history`, `run_prompt_with_history_and_options` and `History::from_turns` are gone. Call `run_prompt_session` with `SessionInputs` instead; build a `History` with `History::new` and `record`. Nothing in Dekopon outside tests called them.
- The `asset.consumed`, `asset.write` and `asset.attached` log lines no longer carry `asset.stored`, `asset.bytes`, `asset.expected_bytes`, `asset.decoded_bytes`, `asset.prefix_bytes`, `asset.scan_bytes`, `asset.write.guest_bytes`, `asset.write.copied_bytes`, `asset.chunk_limit`, `asset.decoded_limit`, `asset.invocation_limit`, `asset.scan_us`, `asset.read_us`, `asset.copy_us`, `asset.validate_us` or `asset.write_us`.
- **Breaking for Rust users:** `dekopon_agent::SessionInvoker`, `dekopon_shell::CommandReport`, `dekopon_shell::CommandReportOutcome`, `dekopon_shell::CommandProposal::report`, `dekopon_broker_protocol::BrokerResponse::CommandRun` and `dekopon_broker_protocol::ResponseEnvelope::command_run`. Outside tests, nothing in Dekopon built, set or sent them.
- **Breaking:** `dekopon-core` drops the unfinished `Supervisor`, `SupervisorError`, `ChildExit`, `OnShutdown`, `Shutdown` and `ShutdownGrace`, `FileTier::MountScoped`, `private_file::{Publish, Published, stage_private_file, publish_staged, sweep_private_directory}`, and the unused `standin` module.
- **Breaking:** the unused half of a spending cap for VMs is gone: `dekopon_agent::grant`, `BrokerLeg::with_grants` and `BrokerLeg::grants`; `Metering::admit_up_to`, `Budget::reserve_up_to` and `Reservation::tokens` in `dekopon-model-token-governor`; `Grant`, `GrantId`, `PlanReading`, `Tally` and `UsageClasses` in `dekopon-broker-protocol`; and `EgressPush.grant` and `EgressReturn::Applied.tallies` in `dekopon-broker`.
- **Breaking:** four public names nothing used are gone: `dekopon_capability::Permission`, `dekopon_broker_protocol::MAX_STREAM_DESCRIPTORS`, `dekopon_broker_host::STDIO_WIT` and `Refusal::fits_ever` in `dekopon-model-token-governor`.
- The broker no longer logs `broker_fd_budget` at startup. Nothing acted on it, and the broker still raises its open-file limit.
- The `job.question` log event and the unread count logged at `gateway.subagent.sealed`; the message spans record both
- The gateway no longer imports the `wakes.jsonl` and follow markers of 0.99 and earlier. If a `wakes.jsonl` lies beside the store, it logs a warning that says what to do and leaves the file alone. When upgrading from 0.99 or earlier, start 0.131 once with `sessions.durable` set first.
- **Breaking:** fourteen `storage` limits: `maxNamespaces`, `maxFilesPerNamespace`, `maxHandlesPerInvocation`, `maxHostCallsPerInvocation`, `maxReadBytesPerCall`, `maxReadBytesPerInvocation`, `maxWriteBytesPerCall`, `maxWriteBytesPerInvocation`, `maxEntropyBytesPerCall`, `maxEntropyBytesPerInvocation`, `lockTimeoutMs`, `finalizationBudgetMs`, `maxActiveInvocations` and `startupMaxEntries`. Take them out of the broker's configuration; they are refused.
- The console's model chat, which could not be started. `--model`, `--endpoint`, `--api-key-env`, `--auth-file`, `--max-steps`, and `model` and `maxSteps` in a profile, are now refused. Use `dekopon-gatewayd chat`.
- `SendGate`, `SendDecision`, `ClientError::AdmissionEnded` and `BrokerClient::set_send_gate`/`send_gate` from `dekopon-broker-protocol`, and `BrokerLeg::with_send_gate` and `CallStart::gate` from `dekopon-agent`.
- `metering.restore`, which refilled token budgets from a telemetry store. Delete the key and set `sessions.durable.path`; `check` refuses a configuration that still has it.
- **Breaking:** the broker's chat memory. `chatMemory` takes only `continuityPolicy`; `route`, `scope: private-conversation` and `interface: jsonl` are refused.
- **Breaking:** WhatsApp's `debounceMs` and `debounceMaxWaitMs` are gone; delete both from your gateway config, or the gateway refuses to start.

### Fixed

- "stop" typed in the main box of a Slack direct message ends everything you have running or waiting there, even when every slot is taken, and says how many answers and jobs it stopped. With nothing running, it says so instead of asking the model.
- In a channel that maps people to their own access, someone who joins another person's turn can now set, list and cancel the channel's reminders and be asked with buttons, under their own grants. The agent used to say reminders were unavailable there.
- The note under a message lists a conversation's files in the order they were sent, so the first picture is on the first line.
- The notice for a job that was running when the gateway restarted says some or all of it may have happened, and to check before running it again.
- A Slack post stopped after part of it was sent is reported as unclear, not as stopped before delivery.
- Files queued for a Slack post that is too long stay queued and go with the next post.
- A command refused because the broker is at its connection limit says only that it did not run, not that it may have taken effect.
- The gateway starts on a catalog file that holds several agents separated by `---`, as `dekopon-gatewayd check` says it will, and an edit to any of them applies without a restart.
- `dekopon-gatewayd check` and startup refuse a config that puts two listeners on one address and port, a wildcard address included, and name both. One GitHub and one WhatsApp transport may still share a `bind`.
- `http.nonPublicHttps` accepts an entry on port 443, such as `mail.internal.example:443`.
- At the workspace disk budget, a queued write whose condition already fails is refused before any idle workspace is emptied to make room for it.
- Discord chats come back by themselves after Discord's daily login limit resets. The gateway no longer spends the last login of the day, which could reset the bot token, and its log says when the limit resets.
- When Slack doesn't say whether an answer's files arrived, the agent's next turn is told they may have, instead of that the send failed, and hears it after a gateway restart too.
- A file from earlier in a chat no longer times out because other chats' files were downloading ahead of it.
- Stop ends a turn at once while it waits for a file to download.
- A repeating wake keeps its time of day after downtime or a late delivery instead of sliding.
- A repeating wake is removed, with one message to the chat, once its person or channel has lost access or its agent no longer answers there.
- When OpenRouter reports that the provider behind it failed, the trace and the log name that provider and its code, and a route with a failover list moves to the next model.
- A provider call still in flight ends when its script is cancelled, instead of at the script's time limit.
- When the broker is out of memory, a command now says so and asks to try again, instead of saying the command could not be run.
- Renaming a provider's file in a nearly full store no longer needs room for a second copy.
- `dekopon-brokerd storage copy` checks that the copy fits before it creates anything, so a copy that is stopped can't leave a store too full for the broker to open.
- When workspaces are full, the error names `reclaimBudgetBytes` if that is the limit that was reached, instead of always naming `maxTotalBytes`.
- A reminder whose chat was given another agent is posted as a plain note when it is due, and a watch, repeating reminder or daily digest there says once at the start that it has ended. Ones passed over earlier and still saved are posted at the first start after the upgrade.
- In local chat, a message or a finished job's result in a channel no longer joins the same person's running direct chat of the same name, nor the other way round.
- A message a subagent accepted just before its token or step limit now reaches its last call.
- An upgrade that finds a saved record it can't read now leaves the gateway's store at its old schema, so the previous release can still open it, and the error names the copy made before the upgrade.
- The backup of the gateway's store gets the same file mode as the store.
- A stop in a followed public thread ends the chat's running turns and jobs, and the next turn is told which jobs a chat's stop ended.
- A stop that Slack delivers again can't end a newer invitation in a public thread.
- A stop that Slack delivers again in a public thread no longer ends what its sender asked after it.
- `return` and `exit` inside `$( )` set its status, so `||`, `if` and `set -e` see the failure.
- Under `set -u`, a missing `$1` stops the script, and `${1:-x}` and `${1-x}` work.
- `${a[@]%x}`, `${a[@]#x}` and `${a[@]/x/y}` change each item of a list.
- A list in a quoted default, such as `"${1:-$@}"`, keeps its items apart.
- `local x="${a[@]}"` stores the whole list and no longer declares a variable for each later item.
- `unset` removes a function or one item of a list, and refuses what it can't remove.
- A connection that fails while a ChatGPT login renews no longer ends the turn. If it never opened, the renewal is tried again; if it dropped later, the turn goes straight to the backup model. With no backup, the reply says the model provider is having trouble.
- A choice on a Slack question starts its turn only once Slack shows it, so a throttled or lost edit no longer leaves live buttons behind.
- A reminder, watch, repeat or digest cancelled while its turn waits in line no longer runs anyway, and `wake cancel` says so when the turn has already started.
- A text file opens even when the chat sends it with no type or as `application/octet-stream`; the gateway works the type out from the file's name and first bytes.
- A Discord rate limit in one channel no longer loses answers or drops messages in other channels. Only a limit Discord calls global holds up the whole bot.
- When the broker runs out of memory for a call, or ends it at its time limit, the agent now reads which write was already sent and answered, so it can check before trying again. When memory runs out before anything is sent, it reads that too.
- A file written with `>` or `>>` before the last `|` of a pipe is still there after the pipe, as in Bash; the script used to read the old text or find no file.
- A background job whose `>>` appended nothing no longer replaces a newer file with an old copy at `wait`.
- Output of a background job started before the last `|` of a pipe no longer lands in a file that the pipe's last command has since replaced with `>`.
- A here-document keeps its last newline, so `while read` sees the last line and text appended to a saved file starts on a new one.
- A here-document joins a line that ends in a backslash to the next one before it looks for the delimiter, so the body no longer ends early.
- `sort`, `uniq`, `cut` and `base64` end their last line with a newline.
- `jq` prints a computed whole number without `.0`, so `echo 10 | jq './5'` prints `2`.
- `sed` takes `^` and `$` without `-E`, and a delimiter inside `[…]`, as in `s/[^/]*$//`.
- `sed` reads `\xHH`, `\oNNN`, `\dNNN` and `\cX` as the character they name, in a pattern without `-E` and in a replacement.
- In Slack group direct messages and invited private threads, a turn started by a finished background job now sees the shared history, and its answer is remembered there.
- A turn started by a finished background job or a subagent's question now shows that it's working, can be stopped with Stop, and asks its questions with buttons.
- A watch, daily digest or reminder that comes due while the gateway is full, out of shell threads or without its broker is tried again within a minute instead of being skipped for a whole interval or lost.
- A reminder or watch ends as "no longer authorized" only when the broker denies it, not when the broker could not answer.
- A reminder whose turn fails posts the note it was set with and the reason, and waits for the chat if it can't be posted.
- A finished background job's notice is kept until it is delivered, across a full gateway and a restart, and is no longer repeated after `wait` has collected the job.
- A followed group turn that was already working when the gateway stopped is told so and saved, and a followed private thread's turn is saved.
- When a running broker refuses a policy or secret map edit, `broker.reload.refused` names the policy, login, binding or capability at fault, as `check` and boot do.
- When Slack briefly limits the app's calls, progress in every running chat goes on after the pause instead of staying frozen until the turn ends.
- A plain "stop" in a Slack thread stops its sender's request before the agent has started on it.
- An answer to a subagent's question reaches only the subagent that asked, also after a gateway restart. The question shows the command to use, such as `dekopon agent message 3.482913 "..."`; `dekopon agent message 3` still reaches every subagent in job 3.
- A subagent's waiting question is dropped when that subagent ends, so it no longer starts a turn that nobody can use.
- A finished Slack checklist no longer ends as "Plan stopped" after many progress notes, and stays in the thread when Slack refuses its last edit.
- A revert to this release or a later one no longer trips over a field a newer release added: the gateway starts, keeps its reminders, jobs and chat memories, and ignores what it doesn't know. Going back past a schema step still needs the backup.
- After Stop or a script's time limit, the agent sees which command was cut off and that it may have completed, so "go on" can check before repeating it.
- When one turn is larger than the history budget, its oldest tool results are shortened first, so the newest ones stay readable.
- An untagged Slack thread reply sent through a connector is no longer dropped when the connector's `*Sent using*` footer follows a space instead of a line break.
- In Slack, files sent with a big table now arrive, instead of the answer saying "Not attached" about a file that was already uploaded.
- In Slack, a long answer with files now arrives whole, instead of losing its middle.

## [dekopon-chart-0.99.21] - 2026-12-25

### Changed

- The chart's sample agent may read and comment only in `example-org`; change the name in its policy's `unless` line.
- Chart 0.99.21 targets core v0.132.0 and renders the `v0.132.0` image tag.

### Removed

- The gateway no longer imports the `wakes.jsonl` and follow markers of 0.99 and earlier. If a `wakes.jsonl` lies beside the store, it logs a warning that says what to do and leaves the file alone. When upgrading from 0.99 or earlier, start 0.131 once with `sessions.durable` set first.
- **Breaking:** fourteen `storage` limits: `maxNamespaces`, `maxFilesPerNamespace`, `maxHandlesPerInvocation`, `maxHostCallsPerInvocation`, `maxReadBytesPerCall`, `maxReadBytesPerInvocation`, `maxWriteBytesPerCall`, `maxWriteBytesPerInvocation`, `maxEntropyBytesPerCall`, `maxEntropyBytesPerInvocation`, `lockTimeoutMs`, `finalizationBudgetMs`, `maxActiveInvocations` and `startupMaxEntries`. Take them out of the broker's configuration; they are refused.

### Fixed

- The chart's sample agent can read a pull request's checks, and its instructions name the flag that pins a review to the head commit.
- Renaming a provider's file in a nearly full store no longer needs room for a second copy.
- `dekopon-brokerd storage copy` checks that the copy fits before it creates anything, so a copy that is stopped can't leave a store too full for the broker to open.

## [0.131.0] - 2026-12-24

### Changed

- `kill` ends a job and every job it started.
- `dekopon-brokerd check --workflows` also decides each step's login, named or default, and refuses a step the broker would refuse `secret-denied`, naming the login. When the secret map can't be read it says once that logins weren't checked.
- The gateway's wait for a missing broker has its own setting, `broker.connectWindowMs`, 30 seconds when unset. A deployment with a raised `broker.ioTimeoutMs` now waits 30 seconds for a missing broker, not the raised time, unless it sets the new key; one with `ioTimeoutMs` below 30 seconds now waits the full 30.
- A stopping broker ends a call that would hold it up and tells its caller, so `serverLimits.shutdownGraceMs` no longer has to cover `hostLimits.maxTimeoutMs`. The grace has to be more than twice `ioTimeoutMs` plus the storage `lockTimeoutMs` and `finalizationBudgetMs`.

### Removed

- **Breaking:** a broker answer no longer carries `InvocationResult.decision` or `InvocationResult.evidence`; upgrade `dekopon-brokerd`, `dekopon-gatewayd` and `dekopon-console` together. The broker's log still records each decision, without the hash in `storage.evidence` and without the `broker.decision_evidence` span.
- **Breaking:** `dekopon-capability` drops `Evidence`, `DecisionReference`, `AuthorizationReceipt`, `AuthorizedInvocation::receipt`, `Serialize` on `AuthorizedInvocation`, and `AuthorizationError::{EmptyDecisionId, InvalidPolicyDigest}`; `AuthorizationGate::authorize` no longer takes a decision id, an authorizing principal or a policy digest.
- **Breaking:** `dekopon-broker` drops `BrokerError::DecisionEvidence`, and `dekopon-storage-host` drops `StorageEvidence.evidence_commitment` and the `evidence_commitment` functions on `StorageHost`, `StorageGrant` and `StorageGrantPreparation`.

### Fixed

- A stop also ends a job that was just starting, and the agent is told which jobs were stopped.
- The stop button answers "Stopped." when it ends only a job or a message waiting in line.
- When someone posts a file in a chat the agent follows and another message then opens the turn, the agent reads that a file was posted, by whom and its name, and in Slack the message and file id to import it with.
- Stop now ends a Slack answer while its files are still uploading: the files aren't posted, and the next turn knows the answer was stopped.
- Opening a GIF no longer ends the turn when the model's provider refuses it. The agent is told to have a command make a still of its frames and open that.
- With attachment summaries on, a picture over 8 MiB no longer keeps later files from getting theirs.
- A question that was waiting out Slack's rate limit no longer appears after the person presses Stop.
- A gateway that is stopping no longer waits for a watch's running check, which could keep chats closed for minutes. The check is dropped and runs again at the next start, and a wake that had already fired is answered after the restart.

## [dekopon-chart-0.99.20] - 2026-12-24

### Changed

- Chart 0.99.20 targets core v0.131.0 and renders the `v0.131.0` image tag.

## [0.130.0] - 2026-12-24

### Added

- `context.request.mail.to` lets a Cedar policy name who a mail is for when it goes to a JMAP mail server, with an example policy in `examples/mail-server`.
- `check --materialized`, boot and reload name each secret whose local source is missing or that its sink would refuse, with the reason and never the value.
- `agentMail.notices: command` opens each turn that may use `mail.list` with the unread count from `mail list --count`, for mail the gateway doesn't keep.
- A secret-map binding can use `sink: httpHeader` with `header: <name>` to send its key in the header a service asks for, such as `X-Api-Key`, instead of `Authorization`.
- `dekopon-gatewayd chat` sends a message and files to a running gateway from a terminal and prints the answer, as text or JSON, with exit codes for failed, refused, full, stopped and timed-out turns.
- `grep`, `cat`, `head`, `tail`, `wc` and `jq` in the agent shell read any number of files in order, name one that can't be read and go on with the rest.
- `grep -l` prints the names of the files that match.

### Changed

- `wake list` shows the reminders of the chat it's asked in.
- **Breaking:** `&`, `jobs`, `wait` and `kill` work for every agent with no permission to grant. The deploy that takes this release and its `gateway-actions` provider must also remove `gateway-actions.start-job`, `start-read-only-probe-job`, `list-jobs`, `wait-jobs` and `cancel-job` and their Cedar rules, or the broker won't start.
- **Breaking:** an unset name as an index into a variable that holds text, such as `${x[isDraft]}` or `x[isDraft]=v`, stops the script and names the `jq` command to use, where it used to give or replace the whole text.
- The broker reloads its own policy, secret map and configuration within seconds of an edit, with or without a gateway, and the gateway reloads only its own files. An edit that one of them refuses no longer holds back the other's, so the two may run different versions until the refused file is fixed.
- The gateway no longer tells agents their step, call and time limits in every prompt. They hear of a limit when they reach it.
- A failed login tells the agent whether to wait, try once more or leave it to the operator, and the broker's secret failure events carry the secret's DRN.
- A table in a Slack answer or edited message wraps its text, so every column fits in the thread. If Slack refuses the table, the answer is sent as before.
- A piped `fs put` now overwrites the file as Bash does, even when an earlier command in the pipe failed.
- A web request refused by host names the host and the hosts the grant allows. The `accounting.http.request` event no longer carries the method and host of ordinary requests; read them on the `http.request` span.
- The local socket ends every message with an `outcome` line, puts `traceId` on every line, accepts files, and answers blank, malformed, misnamed, oversized and unrouted requests with the reason.
- `chat slack import` takes any file in the message, where it used to take only pictures. When it finds nothing, it says to check the message's timestamp.
- A sent file with a chat number is named after it on every chat service, such as `asset-1007.csv`, so two files sent in one chat no longer share a name.
- The example in `wake --help` checks every 10 minutes, and the help says a chat may set a shortest interval.
- A path with `*` that can't be read says file names aren't expanded, and, like `grep -r`, points to `rg` where the agent has it.
- A job that reaches its token budget or step limit partway makes one last model call and answers with what it found and what is left, above the limit line, instead of sending only that line.

### Removed

- The `holdCommit` field, the `settle` request and the `held` reply between the gateway and the broker, and the requests with which the gateway prepared, committed and aborted the broker's reloads. Upgrade the gateway, broker and console together.

### Fixed

- A watch's check no longer sees, waits for or kills the person's jobs, and jobs it leaves running stop when it ends and start no turn.
- A background job started in a digest can only read, like the digest itself.
- Background jobs run in a channel's own reminders, and one that outlives the reply comes back in a turn that can run commands.
- Where a chat doesn't show an answer as it is written, such as Slack, an answer cut off by a dropped model connection is asked for again and then goes to the next failover model, instead of ending the turn with an error.
- A subagent with no instructions or skills now works on OpenRouter's `anthropic/` models, instead of failing before the request was sent.
- A key file that ends in a newline works for HTTP credentials, as it already did for VM logins.
- Files that anyone posts in a group direct message or a followed private thread stay usable by their chat number after a quiet spell or a restart.
- When somebody without access mentions the agent, messages already waiting in that chat still get their turn.
- A renewed ChatGPT or Claude login that could not be written to disk is saved on its next use, so a restart no longer loses it.
- A gateway killed while it was starting no longer deletes the memory of the chat it was reading at the next start.
- The trace shows the method, host and address of web requests that were refused or failed, and the JSON console no longer prints the `http.request` span that carried successful ones.
- When Slack throttles two calls of the same kind at once, the gateway waits out the longer of the two waits instead of the latest one.
- A Slack question whose post Slack never confirmed keeps working buttons: the first press carries on the task instead of saying the question has lapsed.
- A local socket client that closes its sending side still receives its answer.
- The first check of a new watch, repeat or digest continues the turn's call numbers, so the audit no longer mixes its requests with another command's.
- After a token budget stops a job without an answer, the agent's next turn is told that the last one stopped and why.
- Mail to an agent that is no longer in the configuration is refused with "nobody reads mail at NAME", where the sender used to be told it was stored.

## [dekopon-chart-0.99.19] - 2026-12-24

### Changed

- Chart 0.99.19 targets core v0.130.0 and renders the `v0.130.0` image tag.
- An edit to an inline broker configuration no longer rolls the pod when the gateway is disabled, because the broker reloads it by itself.

## [0.129.0] - 2026-12-23

### Added

- A background subagent can ask the agent that started it a question with `dekopon agent message 0 "..."`, and is told where it landed or why nobody can answer.
- The `other-agents` skill and the command help explain when a subagent can ask questions and when a waiting script prevents it.
- `broker_provider_lock_stop` records how long the broker waited to act on a changed provider lock, and whether it was idle.
- `POST /v1/mail/who` lists the mailboxes an agent may send mail to under the current policy, with what each agent is for.
- Every call the gateway makes to Slack is a `slack.request` span in the turn's trace, with its method, status, Slack's error word and any wait Slack asked for.
- A Slack progress cooldown records what started it and its length, and each turn counts the progress calls it skipped in `progress.cooldown_skips`.
- An agent returning to a conversation whose workspace was reclaimed is told once when it was emptied and that files from before then are gone.
- The gateway keeps mail between agents and tells an agent who wrote and how much, without the text.
- The control API lists, reads and sends mail, with a separate operation for writing to another person's agent.

### Changed

- **Breaking:** `$(command)` keeps the text a command printed, as in Bash, where it used to keep parsed JSON. Scripts that relied on the old value change without an error:
  - `[ -z "$x" ]` and `${x:-none}` no longer treat `[]` or `{}` as empty, and `${#x}` counts characters. Use `echo "$x" | jq length`.
  - `for i in $x` and `"${x[@]}"` no longer run once per item of a JSON list. Use `echo "$x" | jq -r '.[]'`, or `echo "$x" | jq -rc '.[]' | while IFS= read -r item; do ...; done` when items hold spaces or objects.
  - `${x[name]}` returns the whole JSON, so `[ "${x[isDraft]}" = true ]` never passes. Use `echo "$x" | jq -r .name`.
  - In a function, `local x=$(... | jq -r .id)` keeps `null` where it used to become empty. Use `jq -r '.id // empty'`.
  - `$PIPESTATUS` gives only the first command's result, where it used to give all of them. Use `"${PIPESTATUS[@]}"`.
- `grep` refuses more than 65,536 patterns and `cut` more than 65,536 positions, and says so.
- Agents see the `wake` and `ask` help pages in the shell tool's text where they hold the grants, and the tool shows a more useful example, names `awk` and explains exit code 126 better.
- `dekopon --help` ends with worked examples for settings, listing models and starting a subagent, and `wake --help` covers time zones and repeating checks.
- The agent's next turn names the files a previous reply could not attach, including in conversations it follows.
- Idle workspaces are now reclaimed by default once workspaces reach 25 GiB (or `maxTotalBytes` if smaller), unpushed changes included; set `storage.fs.reclaimBudgetBytes` to another size, or to `0` to turn it off.
- **Breaking:** the gateway store moves to schema 5, and earlier versions refuse to start on it. The gateway saves `<store>.schema-4.bak` beside the store before it upgrades. To go back, stop the gateway, move the store and its `-wal` and `-shm` files aside, and put that copy in their place; what the store saved since is lost. Copy the `sessions.memory.path` folder before you upgrade and put it back too: 0.128.0 deletes any conversation history that holds a field added in 0.129.0.
- Upgrade brokerd, gatewayd and the console together. A 0.128.0 gateway or console rejects this broker's reply for a session whose workspace was reclaimed.

### Fixed

- `x=$(command)` keeps the text the command printed, even when it is JSON, instead of reformatting it.
- With `set -u`, an unset name in arithmetic or in an array subscript stops the script, as in Bash.
- The end of a turn no longer reads every conversation's journal, which made every reply's cleanup slower as conversations were added.
- One unreadable conversation journal no longer stops other conversations' stored files from being reclaimed.
- After Stop cuts a long Slack answer short, the next turn is told the person saw only the part that was delivered, or none of it.
- Count buffered HTTP response bodies against `maxTotalMemoryBytes`, so the setting covers all the memory a call holds.
- Stop, `kill` and shutdown end a sleeping script within a tenth of a second instead of up to a second.
- A stopped message keeps saying "sending the reply" while its reply goes out, instead of going back to "processing".
- When Slack throttles one kind of call, other kinds keep working in every chat; only the throttled method waits.
- A Slack "working" message, reaction or status whose removal was throttled or timed out is removed by one later try instead of staying under a finished answer.
- A gateway started with `--log-file` that can't start now prints the reason on stderr as well as logging it.
- The chart's `values-pr-summarizer-linter.yaml` sample starts again: it fetches gh through the provider sync hook, drops the removed `maxOutputBytes` and `gh.pull-request.files`, and keeps memory, attachments and wakes on an existing state claim
- The chart's `values.yaml` comments name `sessions.memory.path` and `sessions.durable.path`, put the wake store at `state.sqlite`, and say that `check --probe` tests only OpenRouter models
- A refused chat login no longer stops the gateway. The other chat services keep answering, and a service that is only out of reach at start-up keeps retrying.
- Slack checks its bot token when it reconnects, so a removed app is reported at the next reconnect instead of the next restart.
- A command can take a picture up to 100 MiB, and an agent told a picture is over the 8 MiB viewing limit is told to have a command make a smaller copy or a crop.
- `chat slack import` takes a file up to 100 MiB.
- A changed provider lock no longer closes the broker to everyone while one long call finishes; it keeps answering until no call is open, or until `serverLimits.shutdownGraceMs` passes, and then restarts on the new providers.
- Check the script's time limit and Stop inside the matching loops of sed and grep, and let every time check see Stop.
- `jq` output, `jq -s` input and `local` values are held as text and charged to the shell's value budget as they are held.
- Mentioning the agent in a thread it follows now keeps the messages posted just before the mention, and they no longer start a second turn.
- The example policy for messaging subagents names the gateway `dekopon-gatewayd`, the principal the broker requires of it.
- After Stop, the next turn sees the script that was running and what it had printed, so "go on" can continue from it instead of repeating it.
- A chat whose session folder was left behind by a full disk or a failed clean-up works again once there is room, without a broker restart.
- When the broker's storage fails before a command starts, the agent reads that nothing ran and what to do next, with exit 1, instead of a warning that the command may have taken effect.
- A chat or agent database whose storage folder was only partly created, for example when file handles ran out, is finished on the next visit with its data instead of being refused as corrupt for good.
- When the gateway stops because of its own database, the log names the file, says whether the disk is full or the file is damaged, and says what to do.
- An answer whose files Slack refuses still arrives, naming the files that are missing.
- A question with buttons waits out a Slack rate limit and retries like an answer, and a failure is reported to the person and to the agent's next turn.
- A subagent, or a terminal chat, runs its commands when the model fills in the `as` argument, instead of refusing every one.

### Security

- The `-wasmtime-optimization` images move to Wasmtime 50.0.5, which fixes RUSTSEC-2026-0691, RUSTSEC-2026-0692 and RUSTSEC-2026-0693.

## [dekopon-chart-0.99.18] - 2026-12-23

### Changed

- Chart 0.99.18 targets core v0.129.0 and renders the `v0.129.0` image tag.

### Fixed

- Count buffered HTTP response bodies against `maxTotalMemoryBytes`, so the setting covers all the memory a call holds.
- The chart's `values-pr-summarizer-linter.yaml` sample starts again: it fetches gh through the provider sync hook, drops the removed `maxOutputBytes` and `gh.pull-request.files`, and keeps memory, attachments and wakes on an existing state claim
- The chart's `values.yaml` comments name `sessions.memory.path` and `sessions.durable.path`, put the wake store at `state.sqlite`, and say that `check --probe` tests only OpenRouter models

## [0.128.0] - 2026-12-23

### Added

- Set storage.fs.reclaimBudgetBytes to reclaim the least recently used idle workspaces when writes need room.
- Agents with workspace tools see that disk pressure can discard unpushed changes.
- List running subagents in jobs and queue or steer messages to them with dekopon agent message.
- Choose reasoning effort for one subagent with `dekopon agent spawn --effort LEVEL`.
- Turns with `turso.team-exec` show recent shared note keys and dates so agents can read relevant notes on demand.
- VM boots can carry multiple independently authorized test logins with the caller’s runner bearer.
- Read a running job's bounded output with `jobs --result N`.
- Compare serving gateway and broker files with GitHub blob IDs using `dekopon agent inspect --config`.
- Discover subagent models with `dekopon agent models`. Allow GET, grant `gateway-control.agent.models` and its `secret.use` permit, and add a second token binding for operation `agent.models`, GET, exact path `/v1/subagents`.
- Agent openSkills includes selected skill text and file listings from the first model request.
- Agents with the asset.ls grant can list usable chat files and recover from a wrong file number.
- Plugin help lists capabilities the current chat lacks.
- Each daemon reports hourly how often each call site takes a lock, queue or wait and how long it spends holding and waiting.

### Changed

- **Breaking:** `dekopon:storage` is 0.2.0, and the broker refuses any plugin that imports `workspace@0.1.x` when it loads it. The released fs, git and ripgrep plugins do: rebuild them against this release's SDK and deploy them with this broker. Plugins importing only `jsonl` or `durable-files` keep loading.
- Upgrade brokerd, gatewayd, the console and the gateway-actions and gateway-control plugins together. A 0.127.0 gateway or console rejects this broker's replies for sessions with a workspace and for external work started with a login.
- Storage invocation and spool limits report what they admitted and refused, by call site.
- Each semaphore reports its takes, holds, waits and refusals by call site.
- Named queues report how long items sat and how long senders waited. In dekopon-broker-host, AssetInputs::upcalls now holds an optional dekopon_concurrency::Sender<UpcallRequest, Backpressure>.
- Async lock contention reports `handing over` while a queued successor has yet to take the lock.
- In-process locks report takes, holds and waits by call site. SendGate::new takes a named AsyncRwLock and ChatAssetSource::derivation_lock returns an optional named AsyncMutex.
- Command refusals list this chat’s available alternatives and point to the next command.
- HTTP request limit failures show the grant’s allowance and when to ask an operator to raise it.
- Routes now default to `steering: boundary` so the model finishes its call and sees which reply or question was withheld. Set `steering: abort` to keep the previous default.
- Run jobs in the foreground when background capacity is unavailable, retain 256 finished results and show remaining capacity in `jobs`.
- Print uncollected output from finished jobs before reporting a script limit, including through pipelines.
- Replace the wake and ask_question tools with wake and ask shell commands. Buttons require gateway-actions.ask.
- Show the first watch result and register only watches that are still waiting.
- `wait` preserves output order in shared logs before the next command runs.
- Journaled turns outside Slack rooms replay opening notes and file lists as sent.
- Shell wait prints background output once and makes redirected files available to the script.
- Spawn refusals suggest usable names or point to the list. Untagged replies in followed threads can list and spawn under existing grants.
- Group consecutive waiting posts by speaker in group DMs and identify earlier speakers in followed threads.
- Gateway controls keep using the last published key list during outages and honor key removals on the next successful refresh.
- GitHub webhook turns open with complete event facts in delivery order.
- Update rusqlite to 0.44, Cedar to 4.16 and rustls to 0.23.49 while retaining ring.
- Slow replies, upcall waits, group-stop waits and DNS lookups are traced while they last.
- read_skill lists the agent's mounted names in its schema.
- Denied plugin HTTP requests show the method, query-free path, reason and available plugin advice, and exit with status 126.
- A slow wake query no longer delays new messages. The gateway exits if the query task fails.
- During graceful shutdown, the gateway tells people when it stops active or queued requests, including over local sockets.
- A workspace call that waits longer than the storage lock timeout for another writer's path fails with `io`, and the wait is traced.

### Removed

- The disabled VM stdin login path, helper pin and reserved runner credentials.
- The wake_reason tool is no longer offered on any turn.

### Fixed

- Stop cancels external work with the login that started it, even when a later wait names the default differently, and keeps identical jobs under different logins separate.
- Log and trace events are no longer lost when a call site is first reached while a subscriber is being registered.
- Provider child scripts keep up to 8 MiB of output without display markers and report dropped bytes on stderr.
- The broker no longer starts with a non-root secret segmentPrefix ending in a slash. Startup, reload and check show the corrected path.
- Clients can connect as soon as the broker publishes its socket without a transient unsafe-permissions error.
- Journaled stop and delivery notices survive gateway restarts.
- Bare cat reads its input when an enclosing command redirects output.
- Preserve refused posts, job context, attachment order and interrupted turns. Keep link previews from interrupting answers.
- Background job results shown during a turn stay in conversation history for follow-up questions.

## [dekopon-chart-0.99.17] - 2026-12-23

### Changed

- Chart 0.99.17 targets core v0.128.0 and renders the `v0.128.0` image tag.

## [0.127.0] - 2026-12-22

### Added

- `model.complete` records the request body size, when the connection started taking the body and when it had taken all of it, so a slow call shows whether it waited for a connection, the upload or the provider.
- Gatewayd and brokerd trace waits for a blocking thread, including queue depth, elapsed time and whether the job started or was cancelled.
- ChatGPT and Claude LoginDocument and CredentialMemory support fileless subscription login and caller-managed refresh persistence.
- Deferred workspace commits warn with the workspace path and invocation ID when they overwrite another writer's newer file.
- `dekopon_model_auth::claude` supports native subscription login with PKCE and refresh.
- the broker logs, and `dekopon-brokerd check` prints, who may hold each credential; `check` accepts a secret map with templated sources and refuses the binding shapes boot refuses
- `dekopon:storage` 0.1.3 adds `workspace.commit-files` and SDK `Storage<Workspace>::commit_files` to stage multiple files in one host call and publish them on invocation success.
- Read buffers and workspace files with `jq FILTER PATH`.
- Search fixed strings, limit selected lines and print individual matches with `grep -F`, `-m` and `-o`.
- Select bytes with `tail -c` and number lines with `cat -n`.
- `memory.forgetting: on` on a route lets the agent find the records in a conversation's memory that mention a topic and remove the ones it judges to be about it, for every thread sharing that memory.

### Changed

- Breaking: Set `effort` at the top level on all model kinds. OpenRouter models with a `reasoning` block now fail to load.
- Breaking: The model span attribute `reasoning.effort` is now `model.effort`.
- Unsaved tool results suggest how to recover a read, and broker spool spans distinguish saves from refusals.
- A second OAuth2 refresh or login publish gives up waiting for the lock at its request timeout instead of waiting indefinitely.
- Choose named tool output strategies globally or per route with Codex as the default. Replace limits.spoolOverBytes with limits.toolOutput.
- An invocation's final asset drain ends at the invocation's deadline.
- Background jobs report output totals and storage status in result JSON and completion notices. Large output goes to the conversation workspace except for read-only watch jobs.
- ChatGPT login moved to `dekopon_model_auth::chatgpt`. Login and refresh take a caller-built HTTP client.
- Script receipts report the saved prefix, whole file or refusal and survive preview trimming. Scripts report how many bytes a consumer would miss, and diagnostics after a cut stay visible.
- Shared spools are removed with the last stored receipt. An age sweep collects orphans and protects live turns.
- Upgrade brokerd before gatewayd. The first stored receipt makes that journal incompatible with older gateways, which can delete the entire file, including unrelated turns. Before rollback, stop gatewayd, preserve the upgraded journals separately and point the old gateway at a compatible pre-upgrade snapshot or a fresh directory.
- **Breaking:** each agent lists the credentials it may use under `agents.<id>.credentials.<provider>`, as `default`, `pick` and `egress`; ship the new image and config together
- **Breaking:** `context.selection` is `runner` for a derived runner token and `egress` for an egress push, and each needs its own `secret.use` permit
- Workspace file writes are no longer synced to disk one file at a time. The broker syncs them when it shuts down cleanly, and a power loss or kernel crash before that can lose recently written workspace files or leave them empty.

### Removed

- **Breaking:** `defaultSecretUse`, `agents.<id>.secrets` and `egressProfile.agents` are refused, naming the file and key to move

### Fixed

- OpenRouter chats keep answering after history changes while reusing thinking blocks whose prefixes still match.
- Large tool results can be saved before a conversation first uses its workspace.
- Chat services now reconnect automatically after long outages.
- Gateway warnings and errors now reach the OTLP log exporter.
- Slack thread replies sent through a connector now reach the bot when only the attribution mentions another user.
- Retry the Bedrock server error returned inside HTTP 200 before answer text.
- In a Slack thread that mixes mentions with follow-ups, wakes or jobs, `ask_question` no longer comes and goes from the tool list, which made the model re-read the whole conversation uncached. It is listed on every Slack turn and refused where buttons can't be shown.
- Workspace directory renames now refuse overlong descendant paths before moving anything, keeping files readable and the broker able to restart.
- ChatGPT login, logout and refresh respect completed changes even when a replacement expires sooner.
- ChatGPT token and device-login errors without an OAuth error code no longer include the response body.

### Security

- a broad `secret.use` permit no longer lends an agent a credential its config does not list

## [dekopon-chart-0.99.16] - 2026-12-22

### Added

- the broker logs, and `dekopon-brokerd check` prints, who may hold each credential; `check` accepts a secret map with templated sources and refuses the binding shapes boot refuses

### Changed

- Chart 0.99.16 targets core v0.127.0 and renders the `v0.127.0` image tag.
- **Breaking:** each agent lists the credentials it may use under `agents.<id>.credentials.<provider>`, as `default`, `pick` and `egress`; ship the new image and config together
- **Breaking:** `context.selection` is `runner` for a derived runner token and `egress` for an egress push, and each needs its own `secret.use` permit

### Removed

- **Breaking:** `defaultSecretUse`, `agents.<id>.secrets` and `egressProfile.agents` are refused, naming the file and key to move

### Security

- a broad `secret.use` permit no longer lends an agent a credential its config does not list

## [0.126.0] - 2026-12-18

### Added

- Agents can edit, delete and link to their own Slack messages with `chat slack message edit`, `delete` and `permalink`, each under its own `chat.slack.message.*` grant.
- `cat`, `head`, `tail`, `grep`, `sed`, `cut`, `wc`, `sort`, `uniq` and `awk` read a workspace file by its path, through one `fs cat` call under `fs.read`.
- Cedar request fences can match `context.request.github.owner` and `.repo`, the lowercase names a request to `github.com` or `api.github.com` supplies.
- `dekopon:spawn@0.2.0` gives a plugin its child script's wall time, plugin fuel, peak plugin memory and plugin call count; `@0.1.0` plugins keep working unchanged.
- `listenModels` names a model that hears audio for an agent whose own model can't. The agent gets a `listen_to_chat_asset` tool that returns a transcript of a voice note or audio file, or an answer about it, charged to the agent's token budget.
- A WhatsApp direct message can carry a sticker, a WebP photo, a location or contact cards. The agent opens the picture on demand and reads the coordinates, place, names and phone numbers as text.
- `dekopon-brokerd check` over a kept provider store reports each new host import and each capability that becomes read-only, with the approval hash `provider sync` asks for, as `accessChanges`; `--accept-access-change` shows whether a hash matches and changes no result.
- A script result over `limits.spoolOverBytes` (default 16 KiB) is kept whole, up to 16 MiB, as a file under `spool/` in the conversation's shared workspace; the model and later replays see its first and last lines and a note naming the file and how to read it with `fs cat --lines` or `rg`.
- When a workspace pool is full, the broker evicts its own oldest spool files first, across restarts, and never another file.
- OpenAI-compatible and OpenRouter models can list audio formats in `modalities` (`audio: [ogg, mp3]`). When every model on the route hears a voice note's or audio file's format, `fetch_chat_asset` sends the audio to the model.

### Changed

- A `signedJwt` control binding (no `runnerSecret`) accepts any operation of `[a-z0-9._-]` on one exact GET or PATCH, or one segment-prefix POST, so other services than the gateway can verify these assertions.
- A separate Slack post is now `chat slack message post`, granted as `chat.slack.message.post`, and returns the message's `ts` and permalink.
- the broker returns each plugin call's fuel and peak memory to the gateway, so deploy the gateway and the broker from the same release.
- the provider SDK's `spawn::Exit` has four new public fields, so code that builds or fully destructures it must name them or use `..`.
- chat-completions requests without tools no longer send an empty `tools` array or `tool_choice`.
- The WhatsApp reply to an unsupported message lists every accepted input, including audio and video.
- In a direct message, a message is now remembered with the file list it was sent with, so the next message after a file reuses the provider's prompt cache instead of re-sending everything since the file at the uncached price.
- audio sent to a model is capped at 8 MiB on every transport, not just WhatsApp and Telegram.
- Slack answers are split so each post's tables stay within the table block's limits (10,000 characters of cell text, 100 rows, 20 columns per table), and a table over them is sent as plain text.
- When an answer isn't delivered, the model's next turn is told whether it was refused or may not have arrived, and why.

### Removed

- Breaking: `gateway-actions.post` and `chat-progress --post` are gone, so existing `gateway-actions.post` grants stop working. Pin the chat provider release that carries the `chat slack message` commands and move grants to `chat.slack.message.*`.

### Fixed

- A Slack plan whose agent sends `plan: done` before the last step ends "Plan complete" when the turn answers or asks a question, instead of "Plan stopped".
- A stopped Slack plan no longer leaves unstarted steps pending, which could show as a spinner; they are marked as errors, like the step that was interrupted.
- A Slack answer that Slack refuses for its formatting (`invalid_blocks`, `invalid_blocks_format`, `msg_blocks_too_long`) is sent again as plain text with a line saying the formatting was dropped, instead of being lost.
- A Slack answer post whose connection fails before the request is sent is tried up to twice more. A Slack answer post or edit whose response is lost is never sent again; the person is told the answer may not have been delivered.
- The facts and saved procedures added to a direct message are now one line per saved item, without the turso plugin's SQL, JSON and storage counts, and someone who has taught nothing no longer triggers failed reads against the real plugin.

## [dekopon-chart-0.99.15] - 2026-12-18

### Changed

- Chart 0.99.15 targets core v0.126.0 and renders the `v0.126.0` image tag.

## [0.125.0] - 2026-12-16

### Added

- `broker.providerSync.acceptAccessChange` passes `--accept-access-change` to the provider sync hook, so a chart deployment can approve a provider update that adds host imports.
- A memory plugin may declare an optional `chatMemoryForget` route; with its own Cedar grant, a `memory forget` proposal reaches the plugin with read-write conversation storage and broker-curated `about` and record `ids`.
- A provider manifest can declare `aliases` (`const ALIASES` in the SDK), so a word like `ls` runs `fs ls` with the full command's grants, help, errors and traces.
- Trace spans `broker.command_grant`, `broker.admit`, `broker.storage_grant`, `broker.decision_evidence`, `broker.storage_materialize` and `broker.credential` name the steps between a command's proposal and its plugin's invocation.

### Changed

- A plugin command checks only the capability it proposes, not every configured one, and a storage grant builds the authority surface only for private-conversation storage, which removes two per-call permission sweeps.

### Fixed

- Sending a message to a running Slack task no longer marks its plan list "Plan stopped" with a warning on the current step. The plan keeps going, and the agent's next step updates the same list.
- Starting a direct message with someone who has never taught the agent a fact or procedure no longer records failed `turso.exec` calls for the missing `agent_fact` and `agent_skill` tables.

## [dekopon-chart-0.99.14] - 2026-12-16

### Added

- `broker.providerSync.acceptAccessChange` passes `--accept-access-change` to the provider sync hook, so a chart deployment can approve a provider update that adds host imports.

### Changed

- Chart 0.99.14 targets core v0.125.0 and renders the `v0.125.0` image tag.

## [0.124.0] - 2026-12-15

### Added

- A failed message's `gateway.message` span carries `error.type`, the failure class or the reason the reply could not be delivered.
- A `checkWebhook` transport runs one ordinary turn per HMAC-signed `POST /webhooks/check` under a configured subject and answers in the same response whether it finished (`answered`) or why not (`failed` with its `error.type`, `timeout` after `limitMs`, or `busy`), without returning the reply text.

### Changed

- Trace spans are marked as errors only when something broke: policy refusals, configured limits and a tool's own exit code no longer mark `broker.execute`, while unanswered, abandoned and 5xx web requests now mark `http.request`.
- `model.complete` spans carry `conversation.container` and `conversation.thread`, including for children started with `dekopon agent spawn`, so one filter selects one chat thread's model calls; `prompt.model_turn` no longer repeats the `usage.*` token counts, which stay on `model.complete`.

### Fixed

- A provider whose stdin, or a child script's output, fails mid-read now has its call stopped with an error naming that stream, instead of reading the failure as end of input and acting on a truncated stream.

## [dekopon-chart-0.99.13] - 2026-12-15

### Changed

- Chart 0.99.13 targets core v0.124.0 and renders the `v0.124.0` image tag.

## [0.123.0] - 2026-12-15

### Added

- A secret-map binding with `sink: vmEgressProfile` pushes a file-held token, such as a Claude `setup-token` login, to vm-runner for its exact `allowedHosts` and `allowedPaths`. Such an entry takes no other sink, and a prefix path or no path is refused at load.
- `egressProfile.agents` limits a capability's egress profile to the listed agents. Other agents' VM calls carry no push and need no rule.
- Pressing Stop also ends work a plugin left running elsewhere, when the plugin declares how to end it through the new `dekopon:stop/work` import.
- Read background job output, status and usable asset references by job number after a wait or completion notice, including from a thread reply to the message that started the job.

### Changed

- Every warning and error log line names its `event` in snake_case, its failure class in `error.type` and its cause chain in `error`; the per-line class fields (`category`, `reason`, `failure`, `cause`, `error.kind`, …) and the dotted event names listed in the pull request are replaced.
- `jq --help` in the agent shell now says where it differs from jq: one-line output, large-integer rounding, a silent `debug`/`stderr`, exit 1 instead of 5, and the flags, filters and file input it refuses.
- Partial Discord and Telegram replies report why delivery stopped.
- Gateway reload warnings identify broker failures and generation outcomes.
- Webhook listeners report connections refused at capacity and suppress repeated warnings.
- Compute-heavy plugins yield less often while sharing the broker with short requests.
- The broker skips unrelated providers' permission checks when starting a command.
- Relaxed journal replay keeps conversations across tool changes for every agent, including agents without durable memory.
- One chat service giving up no longer stops the gateway. The others keep answering, and the log says every five minutes which service is down, why and since when.

### Removed

- `gateway_reply_refused` and `gateway_reply_failed` no longer carry a `reason` field with the chat service's description; `service_code` and `http.response.status_code` remain.

### Fixed

- Direct Bedrock routes flag PDFs and Office files as unreadable while keeping them available to commands.
- A local client's stop no longer stops a turn with the same conversation ID in another container.
- Telegram bot tokens saved with stray spaces or line breaks work and stay out of failure logs.
- Provider commands piped into jq on macOS no longer hang waiting for provider or child output to close.
- A provider's JSONL save that fails partway, such as on a full disk, leaves the file as it was, and a broker killed while replacing one keeps the old contents. Replacing a file now needs room for a second copy within `maxRootBytes` and `startupMaxEntries`.
- A daily digest stays scheduled after a failed check, and the channel gets a short note saying why it failed.
- A gateway with no other traffic now acts on the next wake deadline after a delivery ends.
- Agents can correct bad tool calls across multiple turns and finish their answers, with a limit on consecutive invalid attempts.

### Security

- Logged cause chains no longer carry request addresses (including Slack's signed upload address), a model provider's or chat service's own error text however short, refused config values or panic payloads; `console_error` no longer logs the console's report.

## [dekopon-chart-0.99.12] - 2026-12-15

### Changed

- Chart 0.99.12 targets core v0.123.0 and renders the `v0.123.0` image tag.

## [0.122.0] - 2026-12-14

### Added

- The gateway-control provider lets agents pipe a task to a named model with `dekopon agent spawn` and receive the answer in the same turn.
- Operators can look up a Slack message's live stage, elapsed time and outcome with `dekopon-gatewayd message-status`.
- Agents granted gateway-actions.post can send separate messages and files to the current Slack conversation while working.
- People can choose an operator-approved model for new private Slack threads without changing existing conversations.
- Suggest an optional history command when the start of a Slack or Discord thread is missing and the speaker can read it.
- Local replies include a trace ID for finding turns in daemon logs, including failed turns.
- Chat agents can use Claude directly with an Anthropic API key and switch models when credit runs out.
- A worked example for restricting provider reads to the current thread and selecting credentials per agent.
- Preview, save and reset a personal Slack and Discord answer footer with model, effort, steps, tokens, timing, retry and cache details.
- Shell scripts can build, update and iterate over Bash indexed arrays while preserving spaces and empty entries.
- Operators can configure a GitHub login per person so the model can identify whose PRs and issues to look up in shared and direct chats.
- Slack receive traces show the connection's first envelope receipt time and any retry count and reason Slack supplied.
- Chat agents can stream answers and use tools directly through Amazon Bedrock with a Bedrock token or AWS credentials.
- Agents can repeat reminders and checks until cancelled, investigate quietly and report a finding again when it returns.
- Slack agents can show a live checklist for longer tasks and deliver the full answer separately.
- WhatsApp routes can mark the message being answered with 🍊 and clear it when the turn ends.
- List prompt and tool access by route with the offline access command.
- Operators can opt into Exa result counts and estimated costs and image token counts on broker execution records.
- Direct messages recall saved facts and procedure summaries from mounted learning skills before the first model request.
- Slack agents can ask a multiple-choice question and resume the task when the requester selects an answer.
- WhatsApp accepts DOC, DOCX, XLSX, PPTX, RTF, CSV and TXT files for questions in captions or follow-up messages.
- Slack routes can opt into thumbs-up wakes on individual answers.
- Heart and fire reactions privately rate Slack answers without a model call.
- Routes can queue follow-ups as separate turns or let compatible Slack corrections steer the active turn.
- Provider authors can check ordered HTTP exchanges against a built component and inspect requests after a failed call.
- Failover routes continue unanswered calls on the next model after retries, including streams cut off mid-JSON or mid-UTF-8.
- Live chat progress shows when model retries will stop and clears when the model starts answering.

### Changed

- Gateway controls use published RSA keys and identify the acting agent and principal. Replace httpAssertion with signedJwt and per-binding operation, and controlApi.verifierKey with controlApi.jwksUri.
- Broker logs explain provider traps, disk errors, HTTP transport failures and refused OAuth refreshes.
- Persistent chats use gateway memory automatically. Move sessions.journal.path to sessions.memory.path and remove memory.recall.
- Slack group DM threads with separate histories can answer concurrently while channel memory keeps turns in arrival order.
- Discord streams a compact preview and expands it into the finished reply with a step summary and footer.
- Local sockets require listed subjects for messages and stops.
- File transfer traces summarize byte counts, timing and failures once per transfer or writer.
- The gateway warns when a failed Slack conversation lookup drops a mention and identifies missing read permissions.
- Slack group DMs and private threads can reuse cached OpenRouter tool steps after restart for participants with matching grants.
- Kubernetes broker.d reloads preserve the chart’s file selection, keeping hidden grants inactive and ignoring unrelated ConfigMap keys.
- Reject GitHub ID-form patterns in Cedar context.subject like comparisons.
- Agents with watch access are prompted to report PR check results in the original chat after pushing a fix.
- The broker's relaxed continuity policy now preserves journal replay and record reads across tool changes.
- Slack Agent keeps Working and Stop visible through accepted work and delivery without posting generic activity messages.
- File tool errors explain missing permissions, exhausted send allowances and size limits, with guidance on using the original.
- Slack link previews identify the post they expand, and shared room history remembers when Slack supplied a preview without replaying the quote.
- Shell output now reports how many lines were omitted and shows how to search or select a line range.
- Waiting Slack follow-ups no longer become history-only entries after 30 seconds.
- Busy replies now explain that the request wasn't kept and ask you to resend the whole request, including the link.
- Long Slack text answers continue across messages. Stop interrupts delivery between posts, and history keeps the confirmed text.
- Slack reports interrupted answers in the original conversation and remembers only the confirmed answer text.

### Removed

- Failover step attempts and route failoverBackoff settings. Each model controls its own retries.

### Fixed

- An interrupted chat journal write no longer erases earlier turns during cleanup or restart.
- Discord retries slow or rate-limited channel lookups while continuing to receive messages.
- A slow Discord upload no longer delays replies, history reads or attachments in other channels.
- Long Telegram group replies now finish even when Telegram includes a thread ID on an ordinary reply.
- Telegram and WhatsApp retry a rate-limited reply part once and log the reason if it still fails.
- Long cut selections and Base64 pipelines no longer exhaust the default script step budget on ordinary files.
- Pressing Stop on someone else’s Discord reply leaves the partial answer and controls intact.
- Journal replay keeps fitting reviews intact and trims oversized tool results before omitting the newest turn.
- Repeated file sends now tell the agent when the current reply will omit the file.
- Generated pictures remain editable by their original numbers after idle cleanup or a gateway restart while journal history and storage allow.
- Unanswered messages keep active conversations from triggering a pause reminder.

### Security

- Provider sync requires approval for new host imports and write capabilities relabeled read-only.

## [dekopon-chart-0.99.11] - 2026-12-14

### Changed

- Chart 0.99.11 targets core v0.122.0 and renders the `v0.122.0` image tag.
- Kubernetes broker.d reloads preserve the chart’s file selection, keeping hidden grants inactive and ignoring unrelated ConfigMap keys.

## [0.121.0] - 2026-12-14

### Added

- The gateway reminds the agent to recheck live state when a conversation resumes after an hour or more.

### Changed

- Stopped turns explain what went wrong and what to try next, with separate advice for model provider and connection failures.
- Background journal summaries are off by default. To restore all three parts, set `summaries: {}` under the route’s `memory` or `sessions.memory.agents.<agent>`.
- Model calls stop immediately when a provider asks to wait over five minutes before retrying, and chat reports the approximate wait.
- The gateway reloads token limits, credit capacity and refill amounts without resetting spending or interrupting calls.
- Model calls retry transient failures up to twice before any output reaches the caller, with a fresh token budget check for each attempt.

### Fixed

- The bot now says when the model provider declined a request under its policy and stops retrying.

## [dekopon-chart-0.99.10] - 2026-12-14

### Changed

- Chart 0.99.10 targets core v0.121.0 and renders the `v0.121.0` image tag.

## [0.120.0] - 2026-12-12

### Added

- A direct workspace write at the end of a shell pipeline preserves the old file if any producer fails, with or without pipefail.

### Changed

- Console progress and command diagnostics reflect the result of publishing a held workspace write.

### Fixed

- Slack group DMs and invited or followed private threads again share retained journal history across grant changes. New commands still require the current sender’s permissions.

## [dekopon-chart-0.99.9] - 2026-12-12

### Changed

- Chart 0.99.9 targets core v0.120.0 and renders the `v0.120.0` image tag.

## [0.119.1] - 2026-12-11

### Changed

- Slack group DMs and invited or followed private threads with journal recall temporarily receive no prior room turns or journal tools. Existing records remain on disk under normal retention. Repeat necessary context on follow-ups.

### Fixed

- New Slack room records preserve the boundaries between batches of tool calls when private assistant content is removed.

## [dekopon-chart-0.99.8] - 2026-12-11

### Changed

- Chart 0.99.8 targets core v0.119.1 and renders the `v0.119.1` image tag.

## [0.119.0] - 2026-12-11

### Changed

- **Breaking Rust API.** `dekopon_broker_protocol::ConversationKindMatch::Kinds` now holds `Vec<RouteKind>`, a new type without a thread kind, instead of `Vec<ConversationKind>`, and `ConversationMatchProblem::DuplicateKind` and `ImpossibleKind` carry a `RouteKind` in their `kind` field, so code that builds or matches them no longer compiles.
- A thread routes as its parent conversation on every transport, so a route's `kind` is `directMessage`, `groupDirectMessage`, `channel` or `any`, and `channel` matches the channel's threads; a config naming `thread` fails to load and names the fix (GitHub routes use `channel`, the repository).

### Fixed

- In a Slack private channel with journal memory, a thread's first followed reply remembers the turn that started the follow, usually the thread's root.

## [dekopon-chart-0.99.7] - 2026-12-11

### Changed

- Chart 0.99.7 targets core v0.119.0 and renders the `v0.119.0` image tag.

## [0.118.0] - 2026-12-11

### Added

- When people are added to a Slack group DM with history, the gateway carries the group's journal and workspace into the new group DM once it confirms the source.

### Changed

- **Breaking Rust API.** `dekopon_broker_protocol::BrokerRequest` has a new `CarryWorkspace` variant, so exhaustive matches over it no longer compile.
- An uploaded SVG is listed as readable with asset cat when the agent holds asset.cat, and the SVG fetch refusal points there; file contents are claimed only from a read that succeeded.
- On Slack, an answer with images replaces its working message with the answer text and posts the images under it, instead of deleting the working message.
- A followed conversation stays followed when its route's selector changes, because a follow is keyed on transport, agent and the conversation's own coordinates; follows active before this release end once at upgrade and resume at their next invitation.
- Every speaker's room turns in a Slack room thread send one prompt-cache key, so the provider can serve the room's shared prefix from one cache.
- Progress names the subagent's model, and the footer lists it.

### Fixed

- A Slack GIF sent from the picker in a direct message, or beside typed text or a mention, now reaches the agent as its description and link instead of being ignored; history and group-DM recall include it too.

## [dekopon-chart-0.99.6] - 2026-12-11

### Changed

- Chart 0.99.6 targets core v0.118.0 and renders the `v0.118.0` image tag.

## [0.117.1] - 2026-12-10

### Fixed

- Slack explains a rejected model tool-call batch without implying earlier work was undone.
- SVG attachments use their .svg extension in Slack uploads.
- Followed Slack turns with granted progress notes open one configured progress message only after the agent takes the work.

## [dekopon-chart-0.99.5] - 2026-12-10

### Changed

- Chart 0.99.5 targets core v0.117.1 and renders the `v0.117.1` image tag.

## [0.117.0] - 2026-12-10

### Changed

- **Breaking Rust API.** In `dekopon_agent::improvement`, the public `MAX_SUGGESTION_TARGET_BYTES`, `MAX_SUGGESTION_SUMMARY_BYTES`, and `MAX_SUGGESTION_DETAIL_BYTES` constants are now `MAX_SUGGESTION_TARGET_CODE_POINTS`, `MAX_SUGGESTION_SUMMARY_CODE_POINTS`, and `MAX_SUGGESTION_DETAIL_CODE_POINTS`. Their values are unchanged and count Unicode code points.
- A stopped turn keeps the uploads sent with it; they stay bound to its record instead of being reclaimed.

### Fixed

- Operator suggestions accept multibyte text up to the advertised character limits.
- Give actionable guidance when chat asset fetch cannot show an SVG.
- After you stop a turn, the next message still has what you asked and the work that finished before the stop, in every conversation, not only Slack rooms.

## [dekopon-chart-0.99.4] - 2026-12-10

### Changed

- Chart 0.99.4 targets core v0.117.0 and renders the `v0.117.0` image tag.

## [0.116.0] - 2026-12-09

### Added

- steering participants and background jobs can run `dekopon agent spawn`.
- `POST /v1/subagents/{model}` runs a child model loop under the calling turn.

### Changed

- The `dekopon:storage` WIT package is now `0.1.2` (interfaces `jsonl`, `durable-files` and `workspace` too): `workspace` was added under the already-published `0.1.1`. Providers importing storage rebuild against it.
- Memory notes about the current turn now sit after the replayed history, just before the message, on every route.
- A Slack group DM turn tells the agent it is in a group DM.
- A turn stopped by a model rate limit or a model credential failure names that cause in its chat line instead of "Something went wrong on my end"; every other model failure that reaches the stop line, deadlines excepted, uses the failed template.
- OpenRouter assistant messages send tool calls back as the gateway parsed them: id, type, function name and arguments, with empty arguments as {} and object arguments as a JSON string; other fields a provider returns on a tool call are no longer echoed.

### Fixed

- On journal routes the memory notice before the history is now the same on every turn, so on OpenRouter a covered turn's request starts the next turn's first request from a conversation's first turn; the replay note is sent on every journal turn, including one that recalls nothing, and notes about a turn's own memory (missing memory in a thread, a grant boundary, a recall failure, omitted records) sit just before its message and replay with that turn when it was recorded as sent and replays natively on OpenRouter.
- On OpenRouter with `cache.style: automatic`, a journal turn that ran tool steps now replays each step as it was sent, so the next turn's first request starts with that turn's last request byte for byte; turns that took a steer or job notice, turns with attachments or natively shown fetched files, turns whose last request was retried without reasoning, and Slack room turns with tool steps are not covered; it holds while the model, the prompt head and the replayed history stay unchanged and nothing in the turn was cut at capture or replay.
- In a Slack thread someone started by mentioning the bot, their later reply that @mentions only other people no longer starts a turn; in a followed thread the follow judges it like any other reply.

## [dekopon-chart-0.99.3] - 2026-12-09

### Changed

- Chart 0.99.3 targets core v0.116.0 and renders the `v0.116.0` image tag.

## [0.115.0] - 2026-12-09

### Added

- an httpAssertion secret binding may be one POST on a segmentPrefix path; its body is a strict JSON object hashed into the assertion, sent without retries. An authority listed in http.nonPublicHttps may resolve to loopback (127.0.0.0/8 or ::1) when every resolved address is loopback or private unicast.
- `NAME+=word` appends to a shell variable, as in bash.

### Changed

- On follow and Slack Agent routes, outside direct messages, decline_chat_reply is offered on every turn and refused on turns that require a reply; the not-addressed and quiet-mode instructions sit just before the message instead of at the top of the prompt, unless no system prompt, skills or memory notice precedes them.
- The current Slack room message is no longer marked [gateway: current Slack message]; the room memory notice carries the journal-order note instead.
- **Breaking Rust API.** dekopon_broker_host::BrokerHostError::StorageCallRejected carries a typed storage failure class instead of a string; wire codes are unchanged.
- generated files are listed as "<capability> output for <requester>" instead of asset-N.
- Assignments, reserved words and braces are recognised by where they stand in a command, as bash does: `echo {` prints a brace, and `{ echo hi }` is refused because `}` closes a group only as a command.

### Removed

- **Breaking Rust API and wire.** dekopon_broker_protocol::ERROR_OUTCOME_UNAUDITED and the outcome-unaudited response code are removed; terminal evidence can no longer fail to serialize.

### Fixed

- Journal records now keep a turn's reply-mode instruction and its user text as sent, time sample included, so on OpenRouter a committed turn answered in one request without tools replays byte for byte at the start of the next turn's first request; multi-request turns, turns that took a steer or job notice, turns with attachments, and room turns with forwarded content are not covered.
- Captured JSON, job copies of local variables and globals changed inside a substitution are charged against the value budget before they are held, and array reads no longer copy the whole array.
- in a Slack group DM or an invited or followed private thread, every participant shares one live file list and numbering starting at chat-asset:1001, so a number names one file for the whole room. The list ends when the room's last participant conversation ends or the gateway restarts.
- `a[1<<2]=x`, leading redirections before an assignment, and keyword-like arguments no longer open here-documents or turn assignments into commands.
- An operator inside a `${name[...]}` index, such as `${a[x|]}`, is refused by name instead of being dropped from the key.

## [dekopon-chart-0.99.2] - 2026-12-09

### Changed

- Chart 0.99.2 targets core v0.115.0 and renders the `v0.115.0` image tag.

## [0.114.0] - 2026-12-09

### Added

- provider SDK typed workspace storage imports.

### Changed

- in a multi-person conversation on a `recall: platform` route that used the default private scope, an author no broker principal maps is now labelled `unmapped participant` instead of the service id.
- the agent-config view reports `session.memory.level` in place of `session.memory.scope`.
- serde 1.0.230 (1.0.229 was yanked)

### Removed

- `memory.scope`. Every channel, thread and group-DM conversation shares one history among its participants (group DMs sliced by `memory.level`); a DM is still one person's. A route that sets `memory.scope` fails at startup.

### Fixed

- a time-limit stop in a Slack group DM or invited private thread seals its shared history for every participant, not only the speaker.
- dekopon-brokerd check refuses a secret map with no entries or more than 256, as serve does.

## [dekopon-chart-0.99.1] - 2026-12-09

### Changed

- Chart 0.99.1 targets core v0.114.0 and renders the `v0.114.0` image tag.
- in a multi-person conversation on a `recall: platform` route that used the default private scope, an author no broker principal maps is now labelled `unmapped participant` instead of the service id.
- the agent-config view reports `session.memory.level` in place of `session.memory.scope`.

### Removed

- `memory.scope`. Every channel, thread and group-DM conversation shares one history among its participants (group DMs sliced by `memory.level`); a DM is still one person's. A route that sets `memory.scope` fails at startup.

### Fixed

- a time-limit stop in a Slack group DM or invited private thread seals its shared history for every participant, not only the speaker.

## [0.113.0] - 2026-12-08

### Added

- Chart: gateway.control.tlsSecret mounts a TLS Secret holding tls.crt and tls.key read-only at /etc/dekopon-control-tls in the gateway and the gateway config check, for controlApi.certFile and controlApi.keyFile.
- `gateway.room.moved` logs each group-DM history splice with rows injected and dropped.
- the `dekopon:storage/workspace` interface: a durable, path-addressed file tree per conversation (`level: thread | channel`), with lock-free reads, atomic renames and a broker quota under `storage.fs` that refuses writes and keeps serving.

### Changed

- `dekopon_http_host::ErrorCode` and the SDK's `HttpErrorCode` are now one type, `dekopon_core::HttpErrorCode`, re-exported at both old paths; `dekopon_http_host::ErrorCode` gains `as_str()` and `Display`.
- Here-document bodies are read where bash reads them, so the words after a here-document header are lexed in order with the rest of the command.

### Removed

- **Breaking Rust API.** dekopon-broker removes AuditLog, AuditSink, InMemoryAuditLog, TraceOnlyAuditLog, the audit errors and capacity_failure_code, and AuditEvent is no longer public. Broker and BrokerServer lose their type parameter, and Broker::new/start lose the audit argument.
- the rule refusing HTTP and storage authority in one invocation.

### Fixed

- the control API reloads a renewed certificate without a restart and logs why it refused an assertion.
- after people are added to a Slack group DM with history, the moved messages reach the next turn even when more than a page of messages followed the move, and a long moved reply no longer pushes out the oldest moved messages.

## [dekopon-chart-0.99.0] - 2026-12-08

### Added

- Chart: gateway.control.tlsSecret mounts a TLS Secret holding tls.crt and tls.key read-only at /etc/dekopon-control-tls in the gateway and the gateway config check, for controlApi.certFile and controlApi.keyFile.

### Changed

- Chart 0.99.0 targets core v0.113.0 and renders the `v0.113.0` image tag.

## [0.112.0] - 2026-12-08

### Added

- sed takes `-n`, line-number and `$` addresses and ranges, the `p`, `d` and `q` commands, the `s///p` flag and a buffer operand, as GNU sed does, so `sed -n '120,180p'` prints a slice.
- `memory.level: thread | channel` on persistent routes, default `thread`: a Slack group DM keeps one history per thread, and `channel` keeps one history across the group DM's threads.

### Changed

- updated non-Wasm dependencies
- Session limits reload without a restart; new limits apply to new admissions only.
- after upgrading, an existing Slack group-DM thread under the default `level: thread` starts with no recalled history on its next turn; its earlier records leave recall at once and are deleted by the journal sweep.

### Removed

- **Breaking Rust API.** dekopon_telemetry::Install::with_layer is removed; nothing called it.

### Fixed

- The broker refuses a config file, workflow file, provider set, provider lock or secret map whose YAML aliases expand past a fixed byte budget, instead of exhausting memory and aborting at boot or reload.
- Release prep lists a changelog entry repeated across a PR's commits once.
- Streaming a long answer no longer copies the whole cumulative text on every delta.
- a provider's streamed HTTP request that fails in transport returns the error to the provider instead of ending the call as asset-call-rejected.

## [dekopon-chart-0.98.1] - 2026-12-08

### Changed

- Chart 0.98.1 targets core v0.112.0 and renders the `v0.112.0` image tag.

## [0.111.0] - 2026-12-08

### Added

- Config: a skill directory that is a ConfigMap volume root loads through its ..data generation under the same projection trust checks.

### Changed

- Derived chat assets reuse a provider-declared conversion: a capability declares `Reuse::Derived` (SDK `Capability::REUSE`, manifest `reuse`) and the broker host replays its retained result for matching calls instead of converting again, so core names no provider (#1044). HEIC conversions are retained as derived chat assets. It adds the wire fields `AssetRow.derived` and `NewAsset.derivation`, so deploy gateway and broker from the same core version, and a provider declaring `reuse` needs a host from this release. Offered derived-asset candidates are not pinned for the length of a call.
- **Breaking chart values.** `gateway.skills` is a map keyed by skill name, each entry `{configMap, items?}` mounted whole at `paths.skillsDir/<skill>`, and `configCheck.gateway.skills` takes the same shape; `gateway.skills.configMap`, `gateway.skills.items` and `configCheck.gateway.skillsConfigMap` are removed and fail the render by name. Migration: split the skills ConfigMap into one per skill, move each to a `gateway.skills.<skill>` entry, and list `items` only for nested files.

### Fixed

- Under set -e, a failing command inside $( ) no longer ends the script with status 2 and a false "exit inside $( )" refusal; the substitution's status reaches the assignment as in bash.
- Under set -e, a failing command inside a compound or function pipeline stage ends that stage, as in bash.
- > /dev/stderr and > /dev/stdout write to the script's streams instead of a buffer of that name.
- With 2>&1, diagnostics written before an exit or return reach the pipe or value.
- $(( )) reads an empty variable as integer 0 and refuses text that is not a number instead of reading it as 0.
- ${#a[*]} counts the elements of an array instead of the characters of its joined text.
- printf takes a leading -- as the end of options instead of printing it as the format.
- printf formats and echo -e decode octal, hex, Unicode and control escapes to bytes instead of printing them as text.
- base64 - reads stdin instead of encoding the text "-".
- uniq -c prints nothing for empty input instead of a "0 " row.
- printf and echo -e refuse \u and \U escapes that name no Unicode character instead of printing them as text.
- the shell refuses `${#1}`, positional parameter modifiers such as `${1:-x}`, `$[...]`, and `$'...'` inside a double-quoted `${x:-...}` by name instead of reading them as other text.
- grep refuses `\b`, `\w`, `\s` and the other GNU escape classes without `-E` instead of matching their letters, and a pattern with several lines matches any of them.
- awk decodes `\ddd` and `\xHH` string escapes to bytes, so `"\342\234\223"` is ✓ and `"\x27"` is a quote.
- sort -nu keeps one line per number, the first in input order, instead of every distinct line.
- sed drops the backslash of an escaped character in a replacement, so `s/,/\./` writes `.`.
- printf %d prints integers past 2^53 exactly.
- shell stage telemetry counts input bytes once when a stage reads a line and then the rest of its input.
- a wake that comes due while the gateway is saturated waits for its re-offer silently instead of posting the busy reply every 30 seconds.
- in the console, a provider can remove an asset it was handed instead of every removal being refused for capacity.
- a turn that fetches chat images alongside other tool calls sends every tool result before the fetched media, so chat-completions models accept it.
- xargs skips blank input lines instead of running its command with an empty argument.
- an agent that scheduled, watched or cancelled a wake can no longer decline to reply in the same session.
- gatewayd rewrites the durable store's schema backup at every migration, so a rollback after an earlier rollback restores current state.
- gatewayd fails boot on an unreadable or unwritable conversation journal instead of deleting it.
- Shell arithmetic comparisons and test -eq, -lt and the like compare whole numbers exactly, so 64-bit ids past 2^53 no longer compare equal.
- gatewayd delivers GitHub deployment_status and workflow_job webhooks sent for GitHub Actions deployments instead of ignoring them as unclassified.
- gatewayd reports background jobs interrupted by a graceful restart to their chat, as it already did after a crash.
- dekopon-brokerd provider storage starts on a freshly formatted ext4 volume whose root holds lost+found.
- dekopon-brokerd scheduled OAuth2 refresh rotates a short-lived credential once per lifetime instead of on every five-minute tick.
- Under set -e, the shell no longer exits on a failing command inside an && or || list or on a pipeline inverted with !, matching bash.
- break and continue return status 0, an empty case clause returns 0, break or continue past the enclosing loops acts on the outermost loop instead of ending the script, and outside a loop they print a diagnostic and the script continues.
- sed s///i replaces the matched text when lowercasing changes a character's length, and \\ in a replacement writes one backslash.
- sort -n orders lines by their leading number, so the output of uniq -c sorts correctly, and lines with no leading number sort as zero.
- The chart refuses to render when a state subdirectory (providerSet, journal, wakes, oauth2Records, or either ChatGPT credential directory) is named config-check, the directory the config-check hook writes its candidate lock to.
- dekopon-brokerd check --store now deletes store blobs its candidate lock no longer references after each successful check, as provider sync does, so superseded blobs no longer accumulate in the chart's config-check store; a store already at its blob or byte ceiling can still refuse a candidate that needs a download until it is emptied once.
- sort, tail -n, grep -B and jq -s charge each held line or document for its bookkeeping as well as its bytes, so a script of many short lines is refused by the value budget instead of exhausting gateway memory.
- A config-check skill entry without `items` now inherits the live skill's `items`, and a null `items` or skill entry in a values override removes it.
- A `..data` link with a trailing slash is refused as an untrusted projection.
- The shell charges a parameter expansion's value against the script's value budget before building it, so a pattern replacement or a long word of repeated references is refused instead of exhausting gateway memory.
- The shell names ${x} inside $(( )) and the indirect expansion ${!x} when it refuses them, instead of reporting a missing variable name or an empty reference.
- printf reuses its format until every argument is consumed, so printf '%s\n' "$@" prints every argument instead of the first.
- The HTTP host accepts responses labelled Content-Encoding: identity or x-gzip instead of refusing them.
- dekopon-console reports an unreadable or non-PEM OTEL_EXPORTER_OTLP_CERTIFICATE by name instead of as invalid telemetry settings.
- The shell refuses $'…' and $"…" quoting and the anchored replacements ${x/#p/r} and ${x/%p/r} by name instead of reading them as literal text.
- local keeps a number's text as written, so local v=1.10 stores 1.10, not 1.1.
- grep '^$' matches empty lines, so grep -v '^$' drops blank lines.

## [dekopon-chart-0.98.0] - 2026-12-08

### Added

- Config: a skill directory that is a ConfigMap volume root loads through its ..data generation under the same projection trust checks.

### Changed

- Chart 0.98.0 targets core v0.111.0 and renders the `v0.111.0` image tag.
- **Breaking chart values.** `gateway.skills` is a map keyed by skill name, each entry `{configMap, items?}` mounted whole at `paths.skillsDir/<skill>`, and `configCheck.gateway.skills` takes the same shape; `gateway.skills.configMap`, `gateway.skills.items` and `configCheck.gateway.skillsConfigMap` are removed and fail the render by name. Migration: split the skills ConfigMap into one per skill, move each to a `gateway.skills.<skill>` entry, and list `items` only for nested files.

### Fixed

- The chart refuses to render when a state subdirectory (providerSet, journal, wakes, oauth2Records, or either ChatGPT credential directory) is named config-check, the directory the config-check hook writes its candidate lock to.
- A config-check skill entry without `items` now inherits the live skill's `items`, and a null `items` or skill entry in a values override removes it.
- A `..data` link with a trailing slash is refused as an untrusted projection.

## [0.110.0] - 2026-12-08

### Added

- operators turn private prompt overrides on with the gateway-wide `privatePromptOverrides` setting, off by default; while it is off, saved prompts stay dormant and a prompt settings change returns 409.
- Standalone gateway examples for Slack, Discord, Telegram, WhatsApp, GitHub and local transports, each checked offline.
- dekopon-console exports OTLP traces and logs to OTEL_EXPORTER_OTLP_ENDPOINT, with OTEL_EXPORTER_OTLP_HEADERS, when --telemetry is not given.
- Chart: with otlp.caBundle.configMap set, the console container trusts the same CA bundle as the gateway and broker.
- examples/native-readonly renders a same-UID, read-only development setup on the cli-probe provider and smoke-tests it against the release binaries.
- Personal prompt override and reset for Slack direct messages.

### Changed

- updated non-Wasm dependencies
- an active private prompt override replaces the whole authored instruction slot, gateway-wide `systemInstructions` included; rolling back to a gateway older than schema v3 needs the `.schema-2.bak` store backup.
- dekopon-gatewayd, dekopon-brokerd and dekopon-console refuse at start an OTLP endpoint that is not an absolute http:// or https:// URL with a host; such an endpoint could never export.
- Unrecognised broker.d entries are refused at boot and at check instead of skipped.
- The gateway store moves to schema 3; older gateways refuse it.

### Removed

- dekopon-brokerd provider verify; provider precompile now also refuses a component whose declared provider ID differs from its lock, and provider list still checks each blob's size and digest offline.
- **Breaking Rust API.** dekopon_agent::grant removes GrantLedger, GrantRelease, GrantLedgerFailed, GrantRefusal::Ledger and SessionGrants::with_ledger, with the agent_grant_ledger_failed warning; no production code attached a ledger, and a durable grant row belongs at the spend governor's boundary.
- **Breaking Rust API.** dekopon_config::CatalogProblem::Decode, InvalidName and DuplicateResource lose their kind field, and the never-constructed dekopon_config::ConfigError::Decode is removed. Catalog YAML and error text are unchanged.

### Fixed

- after a restart, Slack room journals resume interrupted summaries instead of leaving them stalled.
- Show activity and failures in followed Slack group DMs and keep stale queued chatter as context instead of replying to every message.
- provider sync and sync --locked now delete store blobs the active lock no longer references and report removedFiles and removedBytes, so a long-lived store no longer fills to its blob or byte ceiling and blocks every provider change; a store serves one lock, and a rollback re-downloads the old blobs.
- The HTTP host appends dekopon/<version> and the project URL to every provider request's user agent, so crates.io no longer answers the curl provider with 403.
- A command made only of a failed command substitution, such as $(false), now exits with the substitution's status instead of 0.

## [dekopon-chart-0.97.0] - 2026-12-08

### Added

- dekopon-console exports OTLP traces and logs to OTEL_EXPORTER_OTLP_ENDPOINT, with OTEL_EXPORTER_OTLP_HEADERS, when --telemetry is not given.
- Chart: with otlp.caBundle.configMap set, the console container trusts the same CA bundle as the gateway and broker.

### Changed

- Chart 0.97.0 targets core v0.110.0 and renders the `v0.110.0` image tag.
- dekopon-gatewayd, dekopon-brokerd and dekopon-console refuse at start an OTLP endpoint that is not an absolute http:// or https:// URL with a host; such an endpoint could never export.

## [0.109.1] - 2026-12-07

### Fixed

- A successful follow leave ends sender-only continuation in a private Slack thread without an active invitation.

## [dekopon-chart-0.96.1] - 2026-12-07

### Changed

- Chart 0.96.1 targets core v0.109.1 and renders the `v0.109.1` image tag.

## [0.109.0] - 2026-12-07

### Added

- Slack channel routes can start a turn using an explicit regex and optional instructions.

### Changed

- Use minWatchIntervalMs for recurring wake probes and meteredModels for budget filters.
- Authorize gateway progress, inspection, wakes and background job actions through the broker, and separate job and wake probe runtime limits.
- Replace built-in Slack pull-request link handling with operator-configured message regex triggers.

### Removed

- The built-in ambient.pullRequestLinks setting and implicit PR subscription creation.
- Route follow toggle. Authorize the provider stay and leave actions explicitly in Cedar.
- Route progressNotes. Register gateway-actions and authorize gateway-actions.progress in Cedar.

### Fixed

- Keep Slack room history and private-thread isolation independent of agent-selected follow.

## [dekopon-chart-0.96.0] - 2026-12-07

### Changed

- Chart 0.96.0 targets core v0.109.0 and renders the `v0.109.0` image tag.

## [0.108.0] - 2026-12-07

### Added

- Support a native-only journal projection that preserves original history and explicit memory read-back.

## [dekopon-chart-0.95.0] - 2026-12-07

### Changed

- Chart 0.95.0 targets core v0.108.0 and renders the `v0.108.0` image tag.

## [0.107.0] - 2026-12-05

### Added

- `dekopon-brokerd check --materialized` and boot warn when a fine-grained PAT is bound to `gh.pull-request.status` or `gh.run.read`, which need Checks: Read (GitHub App only).

## [dekopon-chart-0.94.0] - 2026-12-05

### Changed

- Chart 0.94.0 targets core v0.107.0 and renders the `v0.107.0` image tag.

## [0.106.0] - 2026-12-05

### Added

- Invited Slack group DMs and private threads can share participant messages, delivered answers and captured tool exchanges across speakers.

### Changed

- Ending a Slack invitation stops later tool requests from its turns and jobs while preserving sender cancellation of explicitly addressed work.

### Security

- Both the stock runtime and memory-optimized images use Wasmtime 50.0.4 to address fourteen runtime advisories.

## [dekopon-chart-0.93.0] - 2026-12-05

### Changed

- Chart 0.93.0 targets core v0.106.0 and renders the `v0.106.0` image tag.

## [0.105.0] - 2026-12-01

### Added

- Slack cold recall recognizes versioned reply trailers.
- Personal Slack progress settings through mounted gateway control commands.
- Optional broker-authorized HTTPS agent inspection and a mountable gateway-control provider.
- Maintainers can generate the core release prep diff with scripts/release-prep.sh.
- Release prep generates chart notes and requires a new chart version.

### Fixed

- Wake calls accept strict-mode placeholders for schedule, list, and cancel and return argument rejection details to the model.

## [dekopon-chart-0.92.0] - 2026-12-01

### Changed

- Chart 0.92.0 targets core v0.105.0 and renders the `v0.105.0` image tag.

## [0.104.0] - 2026-11-29

### Added

- Allow operator-configured Wasm fuel budgets for individual broker capabilities.
- Import Slack attachments from an earlier message in the current thread.
- Accept HEIC and HEIF image and document attachments from WhatsApp for use as chat assets.

## [dekopon-chart-0.91.0] - 2026-11-29

### Changed

- Chart 0.91.0 targets core v0.104.0 and renders the `v0.104.0` image tag.

## [0.103.0] - 2026-11-29

### Changed

- `signedJwt` secrets derive `kid` from the private key (remove the `kid` field), require `jwksUri` and a `helper` pin, and refuse to sign until the published JWKS serves the key.
- `signedJwt` refuses issuance until the runner attests the helper digest.

## [dekopon-chart-0.90.0] - 2026-11-29

### Changed

- Chart 0.90.0 targets core v0.103.0 and renders the `v0.103.0` image tag.

## [0.102.0] - 2026-11-28

### Changed

- Kubernetes brokers reload projected configuration, policy, and secret-map edits without restarting the pod.

## [dekopon-chart-0.89.0] - 2026-11-28

### Changed

- Chart 0.89.0 targets core v0.102.0 and renders the `v0.102.0` image tag.
- Kubernetes brokers reload projected configuration, policy, and secret-map edits without restarting the pod.

## [0.101.0] - 2026-11-27

### Added

- Gateway and broker configuration checks can compare two configurations and report whether a restart is required.

## [dekopon-chart-0.88.0] - 2026-11-27

### Changed

- Chart 0.88.0 targets core v0.101.0 and renders the `v0.101.0` image tag.

## [0.100.0] - 2026-11-27

### Changed

- gatewayd: `sessions.durable.path` (with `sync`) replaces `sessions.wakes.path`; wakes, follows, Slack thread ownership and job records persist in one SQLite store, and `wakes.jsonl` beside it converts once at first boot.

  **Breaking Rust API.** `dekopon_gatewayd::WakeStoreError` is removed and `GatewaydError::WakeStore` becomes `GatewaydError::Store(StoreError)`. The wakes configuration loses `path` (`WakesConfig.path`, `ResolvedWakes.path`); the store path is `DurableConfig.path`.
  The conversion is one-way: `wakes.jsonl` becomes `wakes.jsonl.converted`, and gatewayd 0.99.0 reads neither the store nor `sessions.durable`, so a downgrade needs the pre-upgrade `wakes.jsonl` and `sessions.wakes.path` restored.

### Fixed

- gatewayd: sealing a journal conversation fsyncs the directory after the rename.

## [dekopon-chart-0.87.0] - 2026-11-27

### Changed

- Chart 0.87.0 targets core v0.100.0 and renders the `v0.100.0` image tag.

Entries for 0.99.0 and earlier are in [the changelog at v0.131.0](https://github.com/dekopon-agents/dekopon/blob/v0.131.0/CHANGELOG.md).
