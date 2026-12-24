# Changelog

All notable changes to Dekopon are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Application headings map to
`vX.Y.Z` Git tags; independently versioned Helm releases retain their full
`dekopon-chart-X.Y.Z` tag name. Release dates are the annotated tagger dates.

## [Unreleased]

## [0.131.0] - 2026-12-24

### Changed

- `dekopon-brokerd check --workflows` also decides each step's login, named or default, and refuses a step the broker would refuse `secret-denied`, naming the login. When the secret map can't be read it says once that logins weren't checked.
- The gateway's wait for a missing broker has its own setting, `broker.connectWindowMs`, 30 seconds when unset. A deployment with a raised `broker.ioTimeoutMs` now waits 30 seconds for a missing broker, not the raised time, unless it sets the new key; one with `ioTimeoutMs` below 30 seconds now waits the full 30.
- A stopping broker ends a call that would hold it up and tells its caller, so `serverLimits.shutdownGraceMs` no longer has to cover `hostLimits.maxTimeoutMs`. The grace has to be more than twice `ioTimeoutMs` plus the storage `lockTimeoutMs` and `finalizationBudgetMs`.

### Removed

- **Breaking:** a broker answer no longer carries `InvocationResult.decision` or `InvocationResult.evidence`; upgrade `dekopon-brokerd`, `dekopon-gatewayd` and `dekopon-console` together. The broker's log still records each decision, without the hash in `storage.evidence` and without the `broker.decision_evidence` span.
- **Breaking:** `dekopon-capability` drops `Evidence`, `DecisionReference`, `AuthorizationReceipt`, `AuthorizedInvocation::receipt`, `Serialize` on `AuthorizedInvocation`, and `AuthorizationError::{EmptyDecisionId, InvalidPolicyDigest}`; `AuthorizationGate::authorize` no longer takes a decision id, an authorizing principal or a policy digest.
- **Breaking:** `dekopon-broker` drops `BrokerError::DecisionEvidence`, and `dekopon-storage-host` drops `StorageEvidence.evidence_commitment` and the `evidence_commitment` functions on `StorageHost`, `StorageGrant` and `StorageGrantPreparation`.

### Fixed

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

## [0.99.0] - 2026-11-27

### Added

- A capability's egressProfile pushes the profile's short-lived tokens to the VM runner in a broker-owned header on every call, after a Cedar secret.use decision on the vmEgressProfile sink.

### Fixed

- Broker configuration and provider state YAML errors no longer expose document contents.

  **Breaking Rust API.** `dekopon_brokerd::ConfigError::Decode` replaces `source`
  with `line` and `column`. `dekopon_brokerd::ConfigError::DecodeFragment` replaces
  `path` and `source` with `line` and `column`.

- Keep macOS descriptor tests on pull requests so merge-queue runs do not wait for macOS runners.

## [dekopon-chart-0.86.0] - 2026-11-27

### Changed

- Chart 0.86.0 targets core v0.99.0 and renders the `v0.99.0` image tag.

## [0.98.0] - 2026-11-25

### Added

- Report core Rust line-count changes on same-repository pull requests.

### Changed

- The Helm chart explicitly keeps broker logs out of pod termination messages.

## [dekopon-chart-0.85.0] - 2026-11-25

### Changed

- Chart 0.85.0 targets core v0.98.0 and renders the `v0.98.0` image tag.
- The Helm chart explicitly keeps broker logs out of pod termination messages.

## [0.97.0] - 2026-11-25

### Added

- Issue short-lived persona JWTs on authorized VM exec stdin.

### Changed

- dekopon-broker adds AuditSink and defaults Broker's audit parameter to it.

## [dekopon-chart-0.84.0] - 2026-11-25

### Changed

- Chart 0.84.0 targets core v0.97.0 and renders the `v0.97.0` image tag.

## [0.96.0] - 2026-11-24

After a journal records audio or video, rolling back to chart 0.82.0 can erase the affected
conversation's journal. Core 0.95.0 treats the new asset kind as journal corruption. If the
deployment needs a fix, roll forward.

### Added

- WhatsApp and Telegram voice notes and video arrive as command-only assets.
- Telegram sends GIF, voice, audio and video replies.
- WhatsApp sends audio and MP4 video replies.

### Changed

- WhatsApp GIF and WebP refusals tell the agent to ask for an MP4 copy.

## [dekopon-chart-0.83.0] - 2026-11-24

### Changed

- Chart 0.83.0 targets core v0.96.0 and renders the `v0.96.0` image tag.

## [0.95.0] - 2026-11-23

### Added

- Broker check logs phase timings at INFO and reports them in JSON.
- Broker check accepts --download-concurrency to bound provider fetches.
- Broker check accepts --provider-verification relaxed to check pinned artifact availability.
- `dekopon-brokerd check --materialized` validates local secret files and fails when a check is skipped.

### Changed

- Raise default route and model output limits for longer tasks.

## [dekopon-chart-0.82.0] - 2026-11-23

### Changed

- Chart 0.82.0 targets core v0.95.0 and renders the `v0.95.0` image tag.

## [0.94.0] - 2026-11-22

### Added

- provider SDK enables clap suggestions so a mistyped flag gets a tip.

### Fixed

- A panicked configuration reload task now stops the gateway or broker with a non-zero exit that names the cause, instead of the gateway serving on without reloads.

## [dekopon-chart-0.81.0] - 2026-11-22

### Changed

- Chart 0.81.0 targets core v0.94.0 and renders the `v0.94.0` image tag.

## [0.93.0] - 2026-11-22

### Added

- Show WhatsApp message types, declared media formats, and admission decisions in receive traces.

### Fixed

- `check-broker` loads providers from the candidate store's compiled cache instead of compiling each component.

## [dekopon-chart-0.80.0] - 2026-11-22

### Changed

- Chart 0.80.0 targets core v0.93.0 and renders the `v0.93.0` image tag.

## [0.92.0] - 2026-11-22

### Added

- The learned-facts skill remembers durable facts and corrections about the person you are serving.
- Instance-scoped provider storage follows a person across conversations and transports with the same agent.
- Copy an agent database into a person’s instance with an offline broker command.

### Changed

- The learned-skills skill describes memory private to the agent and the person it serves.

## [dekopon-chart-0.79.0] - 2026-11-22

### Changed

- Chart 0.79.0 targets core v0.92.0 and renders the `v0.92.0` image tag.

## [0.91.0] - 2026-11-22

### Added

- Report daemon reload, storage sweep, and OAuth record recovery, and log ChatGPT credential loads once per committed change.

### Changed

- Slack transports default to `experience: agent`; an app installed from `examples/slack/manifest-legacy.yaml` must set `experience: classic`, and `check` refuses `indicators.cancelButton` on a transport that relied on the old default.
- Dekopon identifies outbound chat, model, telemetry, and secret requests with a versioned User-Agent and disables automatic retries for telemetry and secret requests.
- `examples/slack/manifest.yaml` is now the Agent profile, paired with `experience: agent`; the classic profile moved to `examples/slack/manifest-legacy.yaml`. Installed apps are unaffected until reinstalled.

### Fixed

- A successful `follow leave` on a Slack Agent thread releases the thread for every sender, so the original requester's unmentioned messages stop waking the agent until a fresh mention.
- Preserve the gateway prompt cache key across power loss after it is saved.

## [dekopon-chart-0.78.0] - 2026-11-22

### Changed

- Chart 0.78.0 targets core v0.91.0 and renders the `v0.91.0` image tag.

## [0.90.0] - 2026-11-20

### Fixed

- Report journal write failures during memory summary panic recovery.
- Show reported token and cache counts on memory summaries, identify the agent and chat session on model completions, and distinguish unknown cache usage from zero.
- Slack mentions receive replies when conversation metadata is unavailable.

## [dekopon-chart-0.77.0] - 2026-11-20

### Changed

- Chart 0.77.0 targets core v0.90.0 and renders the `v0.90.0` image tag.

## [0.89.0] - 2026-11-20

### Added

- brokerd raises its soft open-file limit at startup and logs broker.fd_budget with the spool cap, provider count, in-flight bounds and fd limits.
- OpenRouter-backed models answer the Messages dialect (`/v1/messages`), passed through unchanged.

### Changed

- The example Slack app manifests request canvases:read, so provider-slack's canvas read works on a fresh install.
- broker_connection_failed reports task failures with category panicked or cancelled instead of task-panicked or task-cancelled.
- gateway hydration failures log reason panicked or cancelled instead of panic.
- routes listing push, create, star or deployment events no longer fire.
- Broker reconnect attempts use jitter during restarts while retaining their retry window and delay cap.

### Fixed

- WhatsApp webhook redeliveries no longer queue the same message id twice.
- the broker refuses at startup a secret map where one OAuth2 record path or ChatGPT authFile serves two entries, naming every conflict.
- the wake store is written with file and directory fsync, so a power cut can no longer leave it empty or truncated.
- Messages requests preserve repeated generation fields for inherited models.

### Security

- Panic payloads no longer reach logs, error chains or model-visible text; gatewayd and brokerd install a panic hook that prints only the panic location and class.
- GitHub webhook events take their family from the signed body, and bodies with no recognizable family are ignored.
- a provider call holds at most maxLiveSpoolsPerInvocation (default 32) live asset spools; over it, allocate returns an error naming the limit.
- Update Wasmtime to 49.0.7 in the default build.

## [dekopon-chart-0.76.0] - 2026-11-20

### Changed

- Chart 0.76.0 targets core v0.89.0 and renders the `v0.89.0` image tag.

## [0.88.0] - 2026-11-06

### Changed

- Discord, the local socket and fauxlack refuse an asset send that would carry one reply's attachments past 40 MiB.

### Fixed

- A Slack reply with several images is one message carrying the answer and every image, instead of one file share per image, and a reply may carry up to 10 images on Slack, Discord, the local socket and fauxlack (4 on Telegram and WhatsApp, where each image is its own message; none on GitHub, whose replies are discarded).
- The agent is told an asset it sends is queued until its reply is delivered, a Slack image that fails to upload is named under "Not attached:" in the reply, and the `agent.asset.send` audit record says `dispatched=true` only for an asset the chat service confirmed.

## [dekopon-chart-0.75.0] - 2026-11-06

### Changed

- Chart 0.75.0 targets core v0.88.0 and renders the `v0.88.0` image tag.

## [0.87.0] - 2026-11-05

### Added

- `indicators.strangers` in the gateway config sets the reply to an unmapped sender, `silent` or `{reply: "<text>"}`, per transport, conversation kind and route; omitted, it is "I only answer people my operator has let in. You're not on the list, so I'll pass."

### Changed

- The gateway's refusal, busy, failure, stop, collection and token-budget replies are reworded for any operator; every stop reply says "Anything I already did was not undone."
- The PR-subscription and daily-digest wake prompts say "chat" instead of "Slack".
- `dekopon-console` defaults to the model `gpt-6-luna`.
- AGENTS.md and the README describe the reference deployment without personal detail, and AGENTS.md forbids shipping real names, hosts, paths or IDs from it.

### Fixed

- The conditional-write example, the PR summarizer chart values and the dekopon-policy rustdoc no longer name the maintainer's home paths, principal or host.
- The default reply to an unmapped sender no longer names one household or claims the owner was notified; no notice was ever sent.
- A sender refused by policy is no longer greeted by their principal ID in the conversation.
- A stop word that cancels pending input or only jobs now answers with the route's `stopped` template instead of the built-in text.

## [dekopon-chart-0.74.0] - 2026-11-05

### Changed

- Chart 0.74.0 targets core v0.87.0 and renders the `v0.87.0` image tag.
- The PR summarizer/linter example values send broker telemetry to `http://otel-collector:4318`.

## [0.86.0] - 2026-11-05

### Added

- Slack receive spans record the event subtype and the attachments' shape (count, message-unfurl, is_share presence, whether one quotes a Slack message) as counts and booleans, so a forward whose preview is missing can be told apart from one whose preview was refused.

### Fixed

- a Slack forward whose preview arrives after the message now reaches the agent with its quoted text, attribution and image in the same answer, instead of a bare permalink.

## [dekopon-chart-0.73.0] - 2026-11-05

### Changed

- Chart 0.73.0 targets core v0.86.0 and renders the `v0.86.0` image tag.

## [0.85.0] - 2026-11-05

### Added

- chatMemory.continuityMigration keeps a released broker's memory when its authority is proved unchanged, refuses unproven conversations without resetting them unless onUnproven is fresh-epoch, and dekopon-brokerd check prints the digests it needs.

### Changed

- chatMemory.continuityPolicy takes relaxed or paranoid (the default); stable and authority-bound are refused, and entering relaxed after paranoid no longer reopens an earlier relaxed history.
- The first start rewrites the storage layout so an earlier broker refuses the storage root instead of resetting memory.

### Fixed

- Raising storage, host or memory limits no longer starts paranoid broker chat memory over; it starts a new generation only when the sender's effective authority changes, now including request policy and reachable HTTP destination trust.

## [dekopon-chart-0.72.0] - 2026-11-05

### Changed

- Chart 0.72.0 targets core v0.85.0 and renders the `v0.85.0` image tag.

## [0.84.2] - 2026-11-04

### Fixed

- A message forwarded in Slack reaches the agent with its text and files when Slack sends it as a message unfurl without is_share.
- On a Slack route with follow enabled, an unmentioned reply from the person who started a thread with the agent continues that thread again, as it does on other routes.
- The model no longer reads the agent's own model/steps/time footer back from earlier Slack image answers; the footer stays visible in Slack.

## [dekopon-chart-0.71.2] - 2026-11-04

### Changed

- Chart 0.71.2 targets core v0.84.2 and renders the `v0.84.2` image tag.

## [0.84.1] - 2026-11-04

### Changed

- Update the WebAssembly component toolchain dependencies.

## [dekopon-chart-0.71.1] - 2026-11-04

### Changed

- Chart 0.71.1 targets core v0.84.1 and renders the `v0.84.1` image tag.

## [0.84.0] - 2026-11-03

### Changed

- Update the test fixture WAT parser to 1.262.0 while retaining the pinned component toolchain.
- Gateway and broker console records carry trace_id and span_id without a telemetry block, so one message can be followed across both log files.

### Removed

- The gateway no longer rewrites pre-DRN wake store lines; a pre-DRN line now stops the gateway at start with its line number.

## [dekopon-chart-0.71.0] - 2026-11-03

### Changed

- Chart 0.71.0 targets core v0.84.0 and renders the `v0.84.0` image tag.

## [0.83.1] - 2026-11-02

### Fixed

- Allow configuring vendor probe output tokens with a 1024-token default.
- Keep group-DM events and interactive controls enabled in the Slack Agent app manifest.

## [dekopon-chart-0.70.1] - 2026-11-02

### Changed

- Chart 0.70.1 targets core v0.83.1 and renders the `v0.83.1` image tag.

## [0.83.0] - 2026-11-02

### Changed

- Subjects, principal and route `subjects`, workflow `subject` and `console.subject` are DRNs such as `drn:slack:user:t045p84s5:u07a1mjhnux`, accepted in any case and stored lowercase; attestor `namespaces` are scopes such as `drn:slack:*:t045p84s5:*`.
- A GitHub attestation names the repository and its numeric id (`drn:github:repo-id::<id>`); a principal may map either, and two forms mapped to different principals are refused as `split-subject`.
- A policy whose `drn:` literal or `like` pattern is not canonical lowercase, or that compares `context.subject` with a literal that is not a canonical DRN, is refused at load.
- Pending wakes are rewritten to DRN subjects on first start, keeping the old file as `<path>.pre-drn`; pending GitHub wakes are dropped and counted. Direct-message replay windows and authority-bound memory-chat history start empty once.
- Secret DRNs are spelled `drn:secret:<path>`; mixed case folds to lowercase, and a policy naming a non-canonical `Dekopon::Secret` refuses to load.
- A capability's default secret is usable whenever the capability is, through the broker's own `dekopon-broker-default-secret-use` permit on `context.selection == "default"`; a model-named secret that is not the agent's default needs an owner `secret.use` permit, and owner policy ids may not start with `dekopon-broker-`.
- `defaultSecretUse` may be set at the provider level and takes `httpBasic` or `httpBot` sinks; `agents.<id>.secrets` swaps an agent's default; `check` and boot refuse a default or swap target without exactly one binding for its capability and sink.
- Secret map entries require `destinations` covering every binding host, bindings name `capabilities: [...]`, and new sources `chatgptSubscription` and `githubApp` mint their own tokens.
- A policy comparing `context.subject` with a `repo-id` or `user-id` DRN refuses to load, since `context.subject` is always the name form.
- A provider request that sets its own `chatgpt-account-id` header is refused, as one setting `authorization` is.

### Removed

- `credentialsPath`, the broker credentials file, `credential:`, `agents.<id>.credentials` and the chart's `broker.credentials` are removed; move each entry into the secret map.

### Fixed

- Webhook deliveries and pull request links for GitHub repositories with a dot in the name, such as `dekopon-agents.github.io`, are no longer ignored.

## [dekopon-chart-0.70.0] - 2026-11-02

### Changed

- Chart 0.70.0 targets core v0.83.0 and renders the `v0.83.0` image tag.
- The broker ChatGPT seed note points to the `chatgptSubscription` secret-map entry's `authFile`.
- CI values and the PR summarizer/linter example use DRN subjects and the secret map.

### Removed

- `broker.credentials.inline` and `broker.credentials.existingSecret` are removed; credentials use `broker.secretMap`.
- `secret-credentials.yaml` and its deployment checksum annotation are removed.

## [0.82.0] - 2026-11-02

### Fixed

- Scripts that exceed their deadline report the deadline error instead of cancellation.

## [dekopon-chart-0.69.0] - 2026-11-02

### Changed

- Chart 0.69.0 targets core v0.82.0 and renders the `v0.82.0` image tag.

## [0.81.0] - 2026-11-01

### Added

- `dekopon-gatewayd` and `dekopon-brokerd` accept `--log-file` (with `--log-file-max-bytes` and `--log-file-keep`) to write their console JSON to a private, size-rotated file with a fixed disk ceiling instead of stdout.
- dekopon-brokerd check warns unreachable-capability for a constraint set no permit policy names.

### Changed

- Messages addressed to the bot without a matching route are visible at the default log level.
- A byte-limit failure names maxRequestBytes or maxResponseBytes, the granted limit and the bytes seen when refused.
- OpenRouter models under anthropic/ with no cache block use explicitPrefix caching; cache: {style: automatic} opts out.

### Fixed

- The memory notice no longer moves the first prompt-cache marker, so instructions and skills stay cached across turns.
- Chat document attachments up to 100 MiB are accepted; the limit was 8 MiB.

## [dekopon-chart-0.68.0] - 2026-11-01

### Changed

- Chart 0.68.0 targets core v0.81.0 and renders the `v0.81.0` image tag.

## [0.80.0] - 2026-11-01

### Added

- Proxy `meter` records for VM model calls carry `vm.session`, the jail's launch session; a missing or malformed session header records none.
- A broker execution that launches a VM records the jail's launch session as `vm.session`, the same id its proxy `meter` records carry.

### Fixed

- New tasks receive a runtime-sampled UTC time reference.

## [dekopon-chart-0.67.0] - 2026-11-01

### Changed

- Chart 0.67.0 targets core v0.80.0 and renders the `v0.80.0` image tag.

## [0.79.0] - 2026-11-01

### Added

- A VM guest in `proxy.guests` without `models` runs on its agent's model and generation settings, charged to that agent's budget; a model the VM names is replaced.
- Chat answers name the models used, step count and elapsed seconds in a footer line.

### Deprecated

- `proxy.guests.<subject>.models`; `check` and startup warn for each guest that still lists it.

## [dekopon-chart-0.66.0] - 2026-11-01

### Changed

- Chart 0.66.0 targets core v0.79.0 and renders the `v0.79.0` image tag.

## [0.78.0] - 2026-11-01

### Changed

- Installed provider words unavailable in the conversation say not granted without exposing capabilities.
- Input-schema refusals name the field and error kind without echoing input values.

### Fixed

- Slack messages containing &, < or > reach the agent as typed instead of as HTML entities.

## [dekopon-chart-0.65.0] - 2026-11-01

### Changed

- Chart 0.65.0 targets core v0.78.0 and renders the `v0.78.0` image tag.

## [0.77.0] - 2026-11-01

### Fixed

- PDF documents sent over WhatsApp reach the agent instead of being silently dropped, and unreadable uploads get a reply.

## [dekopon-chart-0.64.0] - 2026-11-01

### Changed

- Chart 0.64.0 targets core v0.77.0 and renders the `v0.77.0` image tag.

## [0.76.0] - 2026-10-31

### Added

- attachment summaries for resident images and documents, off by default (summaries.attachments)

### Changed

- The unrouted chat-memory refusal no longer points at docs/upgrading.md.
- The docs are six files: design, authorization, memory, security-model, deploy and development.

### Removed

- Reference docs that restated the code; the types, `check` and `--help` are the reference.
- Prose rustdoc from the workspace crates, including the provider SDK; its README is the guide.

## [dekopon-chart-0.63.0] - 2026-10-31

### Changed

- Chart 0.63.0 targets core v0.76.0 and renders the `v0.76.0` image tag.

## [0.75.0] - 2026-10-30

### Changed

- ChatGPT login and token refresh run on the async HTTP client; ureq is removed
- The Slack review-channel example lists the fine-grained PAT permissions GitHub offers, says `gh pr checks` fails on private repositories without a `githubApp` credential, and warns against classic PATs.
- The Slack examples describe PAT rotation without a restart, the busy and unmapped-member replies, the expected `check` warnings and accepted placeholders, and link the specific Mac runbook steps in order.
- The Mac runbook gives commands for the service accounts, directories, credential files, plists, upgrade and rollback, and its checks use the chosen example's route (a DM for the starter, a channel mention for the review channel).
- The Mac runbook installs with `brew install dekopon-agents/tap/dekopon` and `brew pin dekopon` instead of whole-tap trust, and recommends macOS 15 or later.
- The manual macOS compatibility check pins the Homebrew tap commit, records the Homebrew and macOS versions, and also proves a direct message on the channel-only Slack route is ignored, an unmentioned owner follow-up is answered, and a `${GITHUB_TOKEN}` in the broker PAT stays literal.
- The generated Homebrew formula's caveats link to the release README install section instead of the conditional-write example.
- The Mac runbook starts the gateway with `--env-file /usr/local/etc/dekopon/gateway/credentials.env` from its launchd plist instead of a shell wrapper that sources the file.

### Fixed

- The Mac runbook no longer claims the gateway retries an absent broker at boot or that OpenRouter limits appear as startup errors, and names the log stream holding each daemon's exit reason.
- The generated Homebrew formula passes the `brew style` line-length check.

## [dekopon-chart-0.62.0] - 2026-10-30

### Changed

- Chart 0.62.0 targets core v0.75.0 and renders the `v0.75.0` image tag.

## [0.74.0] - 2026-10-30

### Added

- `--env-file PATH` on dekopon-gatewayd and dekopon-brokerd loads a private literal KEY=VALUE file before serving, below options and inherited variables, and refuses unsafe files, malformed lines, reserved keys and helper modes without echoing values.

### Fixed

- An unchanged broker reload poll no longer rebuilds the broker and policy every two seconds before answering that nothing changed.

### Security

- Wasmtime moves to 49.0.5 in both builds for RUSTSEC-2026-0422, RUSTSEC-2026-0423 and RUSTSEC-2026-0424.

## [dekopon-chart-0.61.0] - 2026-10-30

### Changed

- Chart 0.61.0 targets core v0.74.0 and renders the `v0.74.0` image tag.

## [0.73.0] - 2026-10-30

### Added

- PR reviews can subscribe their channel thread to quiet re-review when new commits arrive.
- Mapped channels can request a daily threaded digest that runs as the space and list or cancel channel wakes.
- Provide a release-checked read-only Slack starter using the JSONPlaceholder provider.
- Release-pinned Slack Agent review-channel setup with owner and colleague profiles and broker-held GitHub PAT instructions.
- Manual ARM64 macOS Homebrew compatibility workflow exercising released daemons and a pinned provider with local fixtures.
- Native Homebrew integration coverage for private credential loading, Slack Agent PR reads and Stop, cassette replay, authorization refusals and current-user launchd cleanup.

### Changed

- Document the native Mac Slack and OpenRouter operating path, including launchd and budget limits.
- Use the public provider download URL in the local Mac compatibility instructions so the fixture needs no GitHub login.
- Record the successful native ARM64 Homebrew compatibility run while retaining launchd and live-service acceptance limits.
- Record the successful hosted Mac credential, Slack Agent, cassette replay and current-user launchd integration result.
- Require rustix 1.1.6, which fixes truncated SCM_RIGHTS ancillary buffers (a panic on macOS), and test a truncated descriptor receive on Linux and macOS.

## [dekopon-chart-0.60.0] - 2026-10-30

### Changed

- Chart 0.60.0 targets core v0.73.0 and renders the `v0.73.0` image tag.

## [0.72.0] - 2026-10-29

### Added

- the wake_reason tool returns why a turn started.

### Fixed

- GitHub pull_request_review, _comment and _thread deliveries no longer answer 400 malformed.
- a GitHub delivery from a repository with a dot in its name is ignored instead of refused.
- the GitHub run note names its associated pull request as #N or none.

## [dekopon-chart-0.59.0] - 2026-10-29

### Changed

- Chart 0.59.0 targets core v0.72.0 and renders the `v0.72.0` image tag.

## [0.71.0] - 2026-10-29

### Added

- Cedar policies read context.github, the typed facts of every GitHub webhook family; author-set facts can only deny.

### Changed

- Gateway turns, jobs, wake checks and memory summaries share the shell thread budget; the gateway blocking-thread default is 8.

### Fixed

- awk printf %d and %i print nan and inf as nan and inf, without zero padding

## [dekopon-chart-0.58.0] - 2026-10-29

### Changed

- Chart 0.58.0 targets core v0.71.0 and renders the `v0.71.0` image tag.

## [0.70.0] - 2026-10-28

### Added

- an awk builtin with a POSIX subset; everything outside it is refused before input is read
- case patterns match bash globs (*, ?, bracket expressions)

## [dekopon-chart-0.57.0] - 2026-10-28

### Changed

- Chart 0.57.0 targets core v0.70.0 and renders the `v0.70.0` image tag.

## [0.69.0] - 2026-10-28

### Changed

- an ambient PR link from an unmapped or denied poster is ignored without a thread reply
- suggest_improvement has no three-per-session cap; its receipt is unnumbered and its description guides how many notes to send

### Fixed

- the memory notice tells the model that a tool call missing from replayed history is not evidence it did not run

## [dekopon-chart-0.56.0] - 2026-10-28

### Changed

- Chart 0.56.0 targets core v0.69.0 and renders the `v0.69.0` image tag.

## [0.68.0] - 2026-10-28

### Added

- release notes list the published container image digests
- --worker-threads, --blocking-threads, --blocking-keep-alive, --cpu-threads and --shell-threads, with chart values

## [dekopon-chart-0.55.0] - 2026-10-28

### Changed

- Chart 0.55.0 targets core v0.68.0 and renders the `v0.68.0` image tag.

### Added

- Optional `gateway.runtime` and `broker.runtime` values size worker threads, blocking threads and blocking keep-alive, plus gateway shell threads and broker CPU threads; unset or null values render no daemon flags.

## [0.67.0] - 2026-10-28

### Added

- ambient.pullRequestLinks on Slack routes starts a review turn from a pull-request link

### Changed

- shell syntax errors inside $( ), ${ } and here-documents report the script's line

## [dekopon-chart-0.54.0] - 2026-10-28

### Changed

- Chart 0.54.0 targets core v0.67.0 and renders the `v0.67.0` image tag.

## [0.66.0] - 2026-10-28

### Changed

- Shell builtins write their output through one internal writer; no behaviour change.

## [dekopon-chart-0.53.0] - 2026-10-28

### Changed

- Chart 0.53.0 targets core v0.66.0 and renders the `v0.66.0` image tag.

## [0.65.0] - 2026-10-28

### Added

- Memory trace records `gateway_memory_summary_transition`, `gateway_memory_summary_dropped` and `gateway_memory_published`, and expiry reasons and record ids on `gateway_journal_expired`.
- `sessions.memory.summaries` (`concurrency`, `queue`) and per-agent or per-route `hotTurns`, `summaries`, `capture` and `selection` memory keys.

### Changed

- `agent.model.prompt` is split into records of at most 16 KiB with `transcript.segment` and `transcript.segments`, replays journal turns in full and shows opaque reasoning only as `[opaque N B]`.
- Conversation journals use the v3 record format only; older journals are reset at startup.
- Journal-recall routes replay earlier turns as originals, summaries or envelopes within the hot window and `maxBytes`, and summaries are generated after the reply is delivered.
- Memory tools name representations `native`, `summary-<n>` and `metadata`, and refusals list the eligible IDs.
- Model clients stream replayable request bodies.
- Conversation seals are replaced atomically for concurrent readers.

### Removed

- The memory `policy` key with its `routines`, `retain` and routine selection, and the in-memory replay arena.

## [dekopon-chart-0.52.0] - 2026-10-28

### Changed

- Chart 0.52.0 targets core v0.65.0 and renders the `v0.65.0` image tag.

## [0.64.0] - 2026-10-28

### Added

- follow: true on Slack channel and thread routes

### Changed

- Shell threads carry short names visible in ps, and a script that needs more threads than the process allows is refused with a limit error instead of starting.
- dekopon-provider-sdk providers may declare up to 64 capabilities (was 32)

### Fixed

- a follow batch keeps every speaker's text

## [dekopon-chart-0.51.0] - 2026-10-27

### Changed

- Chart 0.51.0 targets core v0.64.0 and renders the `v0.64.0` image tag.

## [0.63.0] - 2026-10-27

### Changed

- OTLP export uses HTTP (protobuf) only; `telemetry.transport: grpc` is refused at config load, and `http` is now the default everywhere, including the console.
- dekopon-provider-sdk-testkit `signed_download` takes ordered API responses with exactly one redirect, so buffered metadata requests can precede a signed download in one invocation

## [dekopon-chart-0.50.0] - 2026-10-27

### Changed

- Chart 0.50.0 targets core v0.63.0 and renders the `v0.63.0` image tag.

## [0.62.0] - 2026-10-27

### Added

- dekopon-provider-sdk-testkit can script one signed download redirect for providers that import dekopon:http/signed-download
- An in-process fauxlack chat service supports disposable multi-participant gateway tests behind the fauxlack feature.

### Fixed

- Shell expansions and read honor the scoped IFS value, including empty fields, quoted joins and escaped input.

## [dekopon-chart-0.49.0] - 2026-10-27

### Changed

- Chart 0.49.0 targets core v0.62.0 and renders the `v0.62.0` image tag.

## [0.61.1] - 2026-10-27

### Fixed

- Bash calls with as on unmapped routes now run as the asker instead of failing with an unknown participant handle.

## [dekopon-chart-0.48.1] - 2026-10-27

### Changed

- Chart 0.48.1 targets core v0.61.1 and renders the `v0.61.1` image tag.

## [0.61.0] - 2026-10-27

### Added

- the bash tool's as argument runs a script under a participant's handle
- Accept fauxlack subjects, chat scopes and delivery identities with mapped space authorization.

## [dekopon-chart-0.48.0] - 2026-10-27

### Changed

- Chart 0.48.0 targets core v0.61.0 and renders the `v0.61.0` image tag.

### Fixed

- The Helm console defaults to the Dekopon image and follows the daemon tag or digest unless explicitly overridden.

## [0.60.0] - 2026-10-27

### Added

- Gateway model clients can trust explicit extraCABundles alongside public roots.

### Changed

- in a mapped channel, every authorized participant's message steers the running turn

## [dekopon-chart-0.47.0] - 2026-10-27

### Changed

- Chart 0.47.0 targets core v0.60.0 and renders the `v0.60.0` image tag.

## [0.59.0] - 2026-10-26

### Added

- Models receive a gateway memory notice when conversation history is omitted, replaced, unavailable, or replayed with reduced fidelity.
- Memory notices report recall or projection failures without assuming which history source was sent.
- broker.execution records process.exit.code when a provider exits non-zero.

### Fixed

- Ordinary provider HTTP no longer returns a redirect Location's query or fragment, which can carry a signed URL's credential.

## [dekopon-chart-0.46.0] - 2026-10-26

### Changed

- Chart 0.46.0 targets core v0.59.0 and renders the `v0.59.0` image tag.

## [0.58.0] - 2026-10-26

### Added

- Broker-mediated signed downloads with credential-free bounded storage ranges.
- Signed-download SDK and host bindings, immutable WIT packaging, and bounded native range coverage.
- Stage bounded asynchronous memory summaries and metering outside reply budgets.

### Changed

- Content-filter refusals retain their provider code.
- Separate workspace, channel and thread coordinates in conversation history and prompt cache keys.
- Keep attachment metadata when its byte source is unavailable.

## [dekopon-chart-0.45.0] - 2026-10-26

### Changed

- Chart 0.45.0 targets core v0.58.0 and renders the `v0.58.0` image tag.

## [0.57.0] - 2026-10-26

### Changed

- Bind captured turns to the model identity reported by the provider.
- Rebuild model continuations from reasoning, text and tool calls.
- a refused host call tells the model why (byte-limit, host-call-limit, denied, invalid-http-request, …) instead of host-call-rejected

## [dekopon-chart-0.44.0] - 2026-10-26

### Changed

- Chart 0.44.0 targets core v0.57.0 and renders the `v0.57.0` image tag.

## [0.56.0] - 2026-10-26

### Added

- Refetch evicted inbound attachments on use and measure attachment storage and inventory costs.

### Changed

- Name attachment use refusals as evicted, platform-gone, revoked or store-failed.
- an Invoke carries at most five asset rows

### Removed

- the RunCommand broker frame

### Fixed

- memory.store and memory.refused events reach OTLP traces and logs again

## [dekopon-chart-0.43.0] - 2026-10-26

### Changed

- Chart 0.43.0 targets core v0.56.0 and renders the `v0.56.0` image tag.

## [0.55.0] - 2026-10-25

### Added

- Keep uploaded attachments in a durable content-addressed store with sessions.assets.path required alongside sessions.journal.

### Changed

- Pipes, the job vocabulary and exit codes now live in dekopon-process.
- GitHub deliveries share one conversation per issue or pull request (or one per repository), queue without steering and coalesce into one follow-up turn.
- Evict re-downloadable attachments before generated files and raise the default attachment budget to 1 GiB.

### Fixed

- a GitHub delivery refused at session admission is answered 503 instead of 200, and repository-less events such as ping are acknowledged.

## [dekopon-chart-0.42.0] - 2026-10-25

### Added

- Keep uploaded attachments in a durable content-addressed store with sessions.assets.path required alongside sessions.journal.

### Changed

- Evict re-downloadable attachments before generated files and raise the default attachment budget to 1 GiB.
- Chart 0.42.0 targets core v0.55.0 and renders the `v0.55.0` image tag.

## [0.54.0] - 2026-10-25

### Changed

- The broker's terminal `broker_exit` diagnostic is written to stderr instead of stdout and OTLP.
- The conversation inventory note lists every file that fits, newest first, and the fetch tool names images and documents explicitly.

### Removed

- The 32-attachment conversation cap and idle expiry for live-generation inventories; one-shot inventories retain their one-hour idle bound.
- The shared command-word parsing API and whole-conversation attachment rows on gateway Invoke calls.

### Fixed

- Brokers that exhaust their shutdown grace period emit the terminal failure diagnostic before exiting nonzero.
- Effective gateway indicator settings are logged at boot and each activated reload instead of on unchanged reload ticks.

## [dekopon-chart-0.41.0] - 2026-10-25

### Changed

- Chart 0.41.0 targets core v0.54.0 and renders the `v0.54.0` image tag.

## [0.53.0] - 2026-10-25

### Added

- Mapped channels can share space-scoped provider storage across their threads.

### Changed

- Shared history in mapped channels persists across speakers, and agent-scoped storage is refused there.
- Space-only grants do not reset private provider storage outside a mapped channel.
- Sealed threads keep their existing refusal behavior when shared space memory is enabled.
- Record space policy error IDs alongside asker policy errors.
- Report every principal with mixed subject kinds during broker configuration validation.
- Name an invalid Discord guild as the tenant before validating its subject.
- Clarify session refusal disclosure, command failure records, and post-merge validation documentation.

### Fixed

- Mount the live gateway catalog in the chart config check so unchanged models bind their baseline.
- Parse an empty OpenAI-compatible tool-call arguments string as an empty object.

## [dekopon-chart-0.40.0] - 2026-10-25

### Changed

- Chart 0.40.0 targets core v0.53.0 and renders the `v0.53.0` image tag.

### Fixed

- Mount the live gateway catalog in the chart config check so unchanged models bind their baseline.

## [0.52.0] - 2026-10-25

### Added

- Report peakRssBytes in precompile/check JSON and peak_rss_bytes on provider compile/precompile spans.
- A Slack or Discord channel subject in principals maps a space; in that channel and its threads every broker decision needs both the asker's and the space's policy to allow it.
- Cedar policies can read principal.kind (person, space, repository or service) and context.startedBy.
- broker.decision records the principal's kind, what started the turn, the attested conversation and, in a space, the space, both verdicts and who denied; broker.policy.loaded and dekopon-brokerd check report the policy and identity digests.
- broker.execution's http.calls carry GitHub's X-GitHub-Request-Id.
- dekopon-brokerd check --workflows refuses a provider set or policy that would break an operator-declared essential workflow
- The chart's configCheck.broker.workflowsConfigMap passes candidate essential workflows to the config-check hook, which now also checks the chart-rendered peers.yaml and refuses a candidate peers.yaml key as the Deployment does.

### Changed

- The operator console ships with Dekopon releases and images while keeping its existing Homebrew install command.
- The script tree now carries cancellation for shell execution.
- dekopon-brokerd refuses a principal whose subjects mix people, channels and repositories.
- Model traces include complete tool definitions for each session.
- Model prompt traces remove the tools field in favor of complete tool definitions.
- Model exchange spans report the tool options sent by each dialect.
- Model prompt trace events are emitted after the model call completes.
- Image transcript summaries identify decoded inputs by SHA-256.
- Provider commands hand unquoted attachment references through one Run frame with only their named rows and descriptors.
- Unquoted shell expansions now split on default IFS whitespace, including command-substitution output.
- TreeContext, CallBudget, RetainedBytes, Limits, LimitExceeded and DEFAULT_* limits now live in dekopon-process.
- Answer every unknown-tool or malformed bash call in the first rejected model turn so the session can recover.
- Log answered tool rejections at warn and unanswered rejections at error.
- Bound ignored bash argument names with the shared telemetry attribute limit.
- dekopon-brokerd check --workflows refuses every step of a workflow file whose via principal more than one candidate identity has, instead of checking the lowest UID's grant.
- dekopon-brokerd check --workflows names the essential workflows file or directory, not the broker configuration, when one cannot be read.
- dekopon_broker::AuthorizedInvocation is renamed CapabilityDecision; the secret-use decision is public as Broker::bind_secret_use and Broker::secret_use_or_default.
- A message that waited behind the conversation's running turn links that turn's `gateway.message`.
- `memory.persist` runs after `gateway.session` ends, as its sibling under `gateway.message`, so `gateway.session` ends at the reply.
- Every span event is named by a stable dotted name (its `audit.event`, or its `event` with `_` read as `.`) instead of prose or a source location.
- `shell.command` records its stage fields once, and `model.complete` reports a failure only as `error.type`, dropping `error` and `error.kind`.
- `outcome` labels are `succeeded`/`failed` on `model.complete` (was `success`), `provider.registry_load`, `provider.compile` and `provider.load_stage` (was `ok`/`error`) and `succeeded` on `asset.spool` (was `ok`); `gateway.progress` labels `outcome`, `class` and `by` in lowercase (was `Answered`, `StepBudget`, `User { via: Button }`).
- Post-reply memory work nests under a new `memory.persist` span, and `gateway.session` carries a `reply.delivered` event at the moment the reply reaches the chat.
- Failed model calls, broker executions and credential refreshes set the OTLP span status to error, and `model.complete` adds `error.type`.

### Removed

- Proposal JSON walks for attachment reference discovery.

### Fixed

- Slack reaction degradation records name the configured transport and classify missing scope or wrong token type.
- Give unmapped chat senders a friendly refusal and a bounded structured owner notice, and name mapped agent-permission refusals.
- Probe newly bound route models with a declared tool, and a built-in image for image models, before accepting configuration checks or reloads.
- Direct messages and private or one-shot turns identify their authenticated participant in gateway prompts and recorded conversation history.
- Prevent long [[ ]] boolean chains from overflowing the native stack.
- Name the enclosing shell construct when its parse nesting is refused, so dispatch guards preserve existing limits without hand-paired body counters.
- dekopon-brokerd refuses a DEKOPON_REGISTRY_CA_BUNDLE file that is a symlink, is not owned by the broker UID, is group/world writable, or sits in an unprotected directory, the same rules as the provider lock.
- Inside double quotes or a here-document, `${x:-w}`, `${x:=w}` and `${x:+w}` keep single quotes in `w` as text and treat backslashes as bash does there, so `echo "[${x:-'a'}]"` prints `['a']`.
- Detached jobs started by a turn and their children spend the starting turn's capability-call budget while retaining their job deadline.
- An `error` field on an event no longer becomes its span's status description, so upstream provider text stays out of span status.
- A long streamed model call keeps its `outcome` and `usage.*` fields on `model.complete`; counters and byte totals are recorded once when the call ends instead of per delta.
- A model transport failure records the whole error source chain, so a TLS failure names the certificate problem instead of only "error sending request".

## [dekopon-chart-0.39.0] - 2026-10-25

### Added

- The chart's configCheck.broker.workflowsConfigMap passes candidate essential workflows to the config-check hook, which now also checks the chart-rendered peers.yaml and refuses a candidate peers.yaml key as the Deployment does.

### Changed

- Chart 0.39.0 targets core v0.52.0 and renders the `v0.52.0` image tag.

## [0.51.0] - 2026-10-24

### Added

- dekopon-brokerd provider commands and check --provider-set trust the PEM roots in the file named by DEKOPON_REGISTRY_CA_BUNDLE, beside the public roots, when that variable is set.
- Providers can ship Agent Skills inside their component with dekopon_provider_sdk::skills!, and dekopon-brokerd provider skills --out DIR exports a locked provider set's skills as skill directories an agent can mount.

### Removed

- dekopon-process now provides only CancelHandle and CancelSignal, whose cancelled() wait is public; ProcessRun, Process, process_fn and the DEBUG process.run and process.node spans are gone.

### Fixed

- A deeply nested `if`, `elif`, `while` or `until` condition is a syntax error instead of a stack overflow that aborts the gateway.
- `$(( ... ))` refuses text between its closing parentheses instead of silently dropping it.
- Shell scripts: a case pattern, comment or here-document inside $( ) no longer ends the substitution early.
- Shell scripts: ${NAME:-word} and its relatives keep a quoted }, ( or /, the word's whitespace and a leading # as bash does.

## [dekopon-chart-0.38.0] - 2026-10-24

### Changed

- Chart 0.38.0 targets core v0.51.0 and renders the `v0.51.0` image tag.

## [0.50.6] - 2026-10-24

### Fixed

- A reply to a turn that took a steered message is posted below that message instead of edited into the earlier progress message.
- Outbound attachments are named for their content type (text/markdown as .md, other text as .txt) instead of .bin.

## [dekopon-chart-0.37.6] - 2026-10-24

### Changed

- Chart 0.37.6 targets core v0.50.6 and renders the `v0.50.6` image tag.

## [0.50.5] - 2026-10-24

### Changed

- Tool-call telemetry uses gen_ai.tool.call.id instead of tool_call.index, with tool_call.position for empty ids.
- Remove TurnEvent::ToolCallStarted; streamed events carry reply text only.
- events_from_transcript requires an explicit TranscriptDialect.
- A capability block naming a capability its loaded provider does not declare now refuses configuration in both strict modes.

### Fixed

- Skip unknown model tool kinds before decoding their function payloads. (#648)
- Preserve snapshot-only Codex messages beside streamed messages. (#650)
- Refuse unfinished Codex calls before tools execute. (#651)
- Deliver Codex refusals as reply text and reject textless output_text parts. (#653)
- Provider-set configuration checks prune stale compiled provider cache entries.
- Policy configuration failures report every Cedar parse error.

### Security

- tokio moves to 1.53.3 (RUSTSEC-2026-0386) and ctutils to 0.4.4 (RUSTSEC-2026-0385), in both the stock and memory-optimized builds.

## [dekopon-chart-0.37.5] - 2026-10-24

### Changed

- Chart 0.37.5 targets core v0.50.5 and renders the `v0.50.5` image tag.

## [0.50.4] - 2026-10-23

### Changed

- The per-conversation mailbox holds 100 steers and follow-ups (was eight); model interrupts per run stay capped at eight.

### Fixed

- A steer that arrived as a turn finished, or during its last allowed step, is no longer stranded; leftover steers run before newer queued input (#657).
- Messages folded into an in-flight steer are no longer replayed as fresh platform history on the next turn (#656).
- A cold chat asset used as a provider input from a nested script no longer panics the session with "there is no reactor running".
- An expired or dropped conversation row releases its retained file at once, so a later admission no longer evicts a live attachment in its place (#658).
- A second completion for an already-retained attachment keeps the stored length and charges the retention budget once (#659).
- A generated base64 image fetched by the model spends its decoded length, the same budget as an identity copy (#660).

## [dekopon-chart-0.37.4] - 2026-10-23

### Changed

- Chart 0.37.4 targets core v0.50.4 and renders the `v0.50.4` image tag.

## [0.50.3] - 2026-10-23

### Fixed

- Shell block and function redirects retain output inside discarded streams.
- Assignment-only shell commands open and truncate redirected buffers.
- Literal assignments preserve the last command substitution exit status.
- Alternating shell expansions return syntax errors instead of overflowing the host stack.

### Security

- the memory-optimized Wasmtime overlay moves to 49.0.4 for RUSTSEC-2026-0378 and RUSTSEC-2026-0379.

## [dekopon-chart-0.37.3] - 2026-10-23

### Changed

- Chart 0.37.3 targets core v0.50.3 and renders the `v0.50.3` image tag.

## [0.50.2] - 2026-10-22

### Added

- `model.complete` records the response id as `gen_ai.response.id`, and OpenRouter's reported cost as `usage.cost`, `usage.upstream_inference_cost`, `usage.upstream_inference_prompt_cost` and `usage.upstream_inference_completions_cost`.

### Changed

- The gateway's prompt cache key (`session_id` on OpenRouter, `prompt_cache_key` elsewhere) is an HMAC-SHA256 of the agent, transport and conversation or route under a gateway-held secret instead of a random value, so it survives evictions, and restarts when `sessions.journal` holds the secret at `prompt-cache-key.secret`; deleting that file resets only routing hints.

### Fixed

- Long Discord, Telegram and WhatsApp replies no longer split inside a Markdown code block; a block that fits moves whole to the next message, and a longer one is closed and reopened with its language tag.
- Long replies are never cut inside a code fence line and never send a whitespace-only message.

## [dekopon-chart-0.37.2] - 2026-10-22

### Changed

- Chart 0.37.2 targets core v0.50.2 and renders the `v0.50.2` image tag.

## [0.50.1] - 2026-10-22

### Changed

- OpenRouter `cache: {style: explicitPrefix}` also marks the end of the replayed history and the newest user/tool message, so tool loops and follow-up messages read their prefix from the prompt cache.

### Fixed

- stock builds use wasmtime 49.0.4, rustls-webpki 0.103.16 and webpki-roots 1.0.10, which fix RUSTSEC-2026-0378, RUSTSEC-2026-0379, RUSTSEC-2026-0382 and RUSTSEC-2026-0381.

## [dekopon-chart-0.37.1] - 2026-10-22

### Changed

- Chart 0.37.1 targets core v0.50.1 and renders the `v0.50.1` image tag.

## [0.50.0] - 2026-10-18

### Added

- the provider testkit's component Harness applies request templates and attested chat slots, so a templated read runs offline through a built component.

### Changed

- The chart's `image.digest` defaults to empty, so the default image is the `v<appVersion>` tag; set `image.digest` to pin.

### Fixed

- a stalled stdout reader no longer blocks `dekopon-gatewayd` or `dekopon-brokerd`; console lines that do not fit a 1024-line, 4 MiB queue are dropped and reported as `telemetry.console.dropped`.
- policy.request.body_opaque is logged only when a policy errored on the unreadable body, not on every denial that carried one.
- the OAuth refresh scheduler logs broker_credential_record_invalid once when a record becomes unreadable mid-run, instead of skipping it silently on every tick.

## [dekopon-chart-0.37.0] - 2026-10-18

### Changed

- The chart's `image.digest` defaults to empty, so the default image is the `v<appVersion>` tag; set `image.digest` to pin.
- Chart 0.37.0 targets core v0.50.0 and renders the `v0.50.0` image tag.

## [dekopon-chart-0.36.2] - 2026-10-17

### Changed

- Chart 0.36.2 targets core v0.49.1 and pins the verified v0.49.1 stock image index.

## [0.49.1] - 2026-10-17

### Fixed

- HTTP request policies see JSON bodies containing nulls or short fractions (decide's request), and a body policy cannot read is present as "opaque" so body-field forbids fail closed with a policy.request.body_opaque reason instead of silently seeing no body.

## [dekopon-chart-0.36.1] - 2026-10-17

### Fixed

- The chart's init container no longer crash-loops with "Permission denied" when broker.privateFiles is set; files are copied before the private directory is handed to the broker UID.

## [dekopon-chart-0.36.0] - 2026-10-16

### Changed

- Gateway configuration, catalog and skills updates become available without a chart-triggered pod restart: the gateway mounts its configuration (a read-only Secret projection, or the `gateway.configDirectory.configMap` directory) at `paths.gatewayConfigDir`, and its catalog and skills ConfigMaps, directly and read-only instead of init-container copies.
- Chart 0.36.0 targets core v0.49.0 and pins the verified v0.49.0 stock image index.

## [0.49.0] - 2026-10-16

### Changed

- A prompt session fixes its offered tools, including whether `fetch_chat_asset` is offered, when it starts, so Codex requests keep a stable prefix across image fetches and asset changes.
- `dekopon_agent::AssetSource` implementors provide `offers_fetch`, asked once per session, instead of `is_empty`.

### Fixed

- A malformed or mistyped ChatGPT auth file no longer has its field values copied into the gateway's boot error, logs or the auth CLI; errors name the file, the field and the expected shape.
- dekopon-brokerd names the problem in a version-mismatched or incomplete ChatGPT auth file instead of "credential status unavailable".
- An unreadable ChatGPT auth file reports its I/O error instead of a parse error at line 0, column 0.
- A gateway reload refused because the guest model proxy could not be rebuilt now names the model and credential variable it lacks.
- The GitHub App credential refresh span records the token endpoint's HTTP status.

## [dekopon-chart-0.35.0] - 2026-10-16

### Added

- `broker.privateFiles` copies broker-only Secret keys into `<configDir>/private` as `0600` files under a broker-owned `0700` parent that the gateway never mounts, and `broker.oauth2Records` gives `oauth2Refresh` records a durable broker-owned subdirectory of the state claim, so both stay owner-only across restarts.

### Changed

- Chart 0.35.0 targets core v0.48.0 and pins the verified v0.48.0 stock image index.

## [0.48.0] - 2026-10-16

### Added

- Gateway route, instruction and model edits, including same-name model edits, reach subsequent turns and guest-proxy calls without restarting; queued follow-ups use current routes and grants, and the credential owner and collected conversations are kept.
- Skills mounted from a read-only Kubernetes ConfigMap projection load directly and pick up ConfigMap edits on the next reload.
- A refused broker reload records each problem's reason, naming the file and hygiene check, alongside the problem count.
- Session spans identify their activated generation, and reload records report safe outcomes and changed categories.
- Verified GitHub webhooks can start silent, broker-authorized repository turns on the shared webhook listener; GitHub webhook identity and route configuration is checked at load.
- `refresh: scheduled` `oauth2Refresh` sources are rotated by the broker during idle periods, keeping credentials live without provider traffic.
- Gateway configuration load validates memory retention and representation policies and warns when persistent memory has no journal.
- Memory decider selection names its provider profile (backend, model and whether probabilities are required) and sends only typed metadata evidence.
- Bounded script request and result evidence is preserved in memory for later turns.
- Conversation windows publish stable packed snapshots without invalidating active readers.
- Journal-backed conversations can generate bounded progressive memory parts after replying, without saving unretained originals.
- Journal-backed persistent conversations can pin eligible representations and read retained records on demand.
- Journal-backed chat replay can choose retained historical detail and reports the actual prompt representation and signed byte savings.
- Discord channel/thread routes with `follow: true` can receive unmentioned follow-up replies after a quiet pause once a `dekopon-provider-follow.stay` invitation succeeds, and participants can end follow with the stop word or an agent-initiated leave.
- A Discord follow turn that ran capability work and declines on its final step posts the fixed unreported-work warning, stays failed, and neither leaves nor refreshes its ticket; every other failed, refused, sealed or cancelled follow turn posts nothing.
- Prompt and execution records show offered tools and the loaded provider artifact digest.
- Model charge records identify returned failure kinds for accounting.

### Changed

- Decision references and authorization receipts carry a validated `policyDigest` instead of `policyRevision`; broker decision and execution audit records omit `policy.revision`, and the audit documentation names policy digests and identifiers without a revision.
- `Broker::new` and `Broker::start` no longer take a policy revision; drop the argument.
- Journal-backed conversations retain eligible turns beyond prompt-window eviction and reset incompatible journal files on upgrade.
- Journal retention caps each agent's stored history and evicts the oldest whole turns across conversations.
- Cold journal recall keeps only eligible recent turns resident while older records stay on disk.
- Journal-backed platform chats retain tool evidence without duplicating platform chat text.
- Unaddressed Slack Agent owned-thread continuations, like Discord follow turns, are told to give a specific, useful reply, to call `decline_chat_reply` for thanks, side talk or requests they cannot help with only before any capability work, and after work to report what happened instead of declining, even when leaving was requested.
- Gateway checks report independent parsed-stage failures and name malformed configuration files.
- Boot and check diagnostics refer to a rejected credential name, binding, route reference, budget entry or model by its position instead of repeating the rejected value.
- A writable target of a projected gateway configuration key is refused as an insecure projection instead of an insecure file.

### Fixed

- Malformed broker credentials files no longer echo file values in their decode error.
- Credential parse failures no longer include untrusted authentication values.
- Short-lived routes no longer clear conversation seals needed by longer-lived routes.
- Conversation seals expire at the route forget interval even when journal memory is retained longer.

### Security

- Gateway boot refuses untrusted projected sources and candidates changed during preparation, including a catalog whose skill files change during preparation.
- Gateway catalog, instruction and skill files must be owned by the gateway user, or by root on a read-only mount, and not be group- or world-writable; a symlinked file loads only as a read-only Kubernetes projection, and a non-projected catalog directory must be owned by the gateway user.

## [dekopon-chart-0.34.0] - 2026-10-15

### Changed

- Prepare chart 0.34.0 for core v0.47.0; pin the published image index in a separate reviewed change.

## [0.47.0] - 2026-10-15

### Added

- Every admitted outgoing HTTP request emits a `broker.decision` record with `decision.point=http.request`, its determining `policy.ids`, and `policy.error_ids`/`policy.errors_present` for evaluation errors; invocation decisions carry `decision.point=invocation`.
- `/dev/null` is an empty input operand for grep, sort, uniq, wc, cut, head and tail.
- Slack forwards retain their quoted text, original author/channel/time labels and inline files in chat and in platform recall, under the forwarding speaker.
- grep, sort, uniq, wc, cut, head and tail read one named redirection buffer as an input operand (`-` is stdin); a name that is not a buffer is refused without touching host files.
- Shell jq accepts --arg NAME VALUE, binding $NAME to the exact string value (repeated names keep the last value; --argjson is refused); the stage's filter and bindings are charged against the value-byte budget while it runs.
- Broker policy can inspect bounded outgoing HTTP request facts and refuse a request before DNS or credential injection.
- Outbound `video/mp4` attachments are named `asset-N.mp4`; Slack, Discord and the local transport deliver them after an authorized `asset.send`, WhatsApp refuses them before upload, Telegram's API rejects them after upload, and the model is never shown one.
- chart `gateway.proxy` (`enabled`, `port`, `tlsSecret`) renders a gateway-only container port, a `vm-proxy` ClusterIP Service port and a read-only TLS Secret mount in the gateway and the config-check hook; disabled renders nothing; enabled refuses a port outside 1-65535 or a missing Secret, and with inline `gateway.config.inline` refuses a missing `proxy:` block or a `proxy.bind` port different from `gateway.proxy.port`.
- `oauth2Refresh` sources adopt the refresh seed at `seedPath` under the record lock on first use and whenever its digest changes, in Live or Sealed state, abandoning the previous token family; the rotation is saved before access is served, an unchanged seed is never sent again, a missing seed leaves an existing Live record serving, a missing record without a seed refuses as `missing` without HTTP, and entries sharing a `recordPath` must share one `seedPath`.
- `broker.credential.sealed` audit event when an `oauth2Refresh` family seals: public DRN, Unix `since`, bounded `cause` (`reauthorization-required` or `bootstrap-reflected`) and the static re-seed instruction; never a token, digest or path.
- Shell grep accepts -q/--quiet (status only, closing upstream at the first match) and -A/-B/-C context windows (ordered, `--` between disjoint groups, -n marks matches with `:` and context with `-`); head accepts -c N/--bytes N for the first N raw bytes (zero closes input unread; -c with -n is refused).
- `indicators.reaction.working: on` adds a working reaction beside native status or typing, and `auto` falls back only when neither surface is active, including after a typing failure.
- `indicators.status: off` and `indicators.typing: off` suppress that surface for the route and kind, including Slack's native status hand-over and restore around a `statusText` note.
- dekopon-policy exposes PolicyEngine::authorize_http, which evaluates guarded request forbids against bounded HTTP request facts as context.request (method, url host/path/query, lower-cased guest headers, and a representable JSON body of at most 16 KiB); the broker does not call it yet.
- A capability's owner-authored `defaultSecretUse: {drn, sink: httpBearer}` supplies the public DRN proposal when a request omits one; an explicit proposal wins, and the private binding and separate Cedar `secret.use` decision still apply, so a missing binding or grant denies without injecting anything.
- Shell text builtins (grep, sort, uniq, wc, cut, head, tail, xargs, jq) accept bundled short flags, attached and --key=value option values, -- as the option terminator, and head/tail --lines N; provider command arguments are unchanged.
- Gateway `indicators` resolve from `sessions.indicators`, `transports[].indicators`, `indicators.conversations.<kind>` and `routes[].indicators`; the last layer wins, absent or null inherits, resolved `mode: off` suppresses every indicator, and each route/kind logs a bounded `gateway_indicators_effective` record.
- `githubApp` broker credentials mint and renew GitHub App installation tokens, optionally downscoped to repositories and permissions.
- Refuse malformed HTTP request policies at broker startup and report all parsed violating policy IDs.

### Changed

- `dekopon_broker::AuditLog` implementors must be `'static`.
- A Slack forward whose files push the message past ten attachments is refused with the existing "too many attachments" reply instead of being admitted with the forward ignored.
- An outgoing HTTP method token with lowercase letters is refused before the grant check and is never sent.
- an `oauth2Refresh` refresh answered with `invalid_grant`, `refresh_token_reused`, `refresh_token_invalidated` or `refresh_token_expired`, or whose access token reflects a refresh token or the seed, seals the record durably; a sealed record refuses every use without HTTP until a changed seed arrives.
- other `oauth2Refresh` 4xx responses, including non-JSON bodies, are `rejected` and leave the record Live for the next attempt instead of being `malformed`.
- an `oauth2Refresh` rotation or seal whose atomic save fails refuses the resolution as `io` instead of returning the unsaved access token; `broker.credential.refresh_save_failed` no longer carries the record path or I/O error. After a restart the on-disk predecessor may be spent again, seal on the reused-token reply and require a new seed.
- the `broker.credential.refresh` span carries `trigger = use`.
- Fetched chat assets carried in one model request (images, documents and clamped text) are bounded at 40 MiB decoded; a crossing `fetch_chat_asset` refuses, names the unseen `chat-asset:N` and leaves earlier assets in the request; the 8 MiB per-asset, 60 s per-fetch and `sessions.assetRetentionBytes` bounds are unchanged.
- `oauth2Refresh` records are tagged version 2 (`state: live` with `lastRefresh`, or `state: sealed`); a version-1, untagged, inconsistent or unknown-field record is refused as `malformed` on each use while other secrets keep serving; delete the record and re-enroll a version-2 one.
- `oauth2Refresh` sources accept `refresh: lazy | scheduled` (absent means `lazy`) and an absolute `seedPath` distinct from the record and the map; both are validated at boot only; scheduled refresh arrives in a later release.
- A reflected OAuth rotation (access token equal to a refresh token) is refused before saving instead of being stored already expired.
- A secret map that fails strict parsing reports the error class, line, column and schema field name, never the offending value.
- Working reactions and steer acknowledgement reactions default off (`reaction.working`, `reaction.seen`); WhatsApp refuses `reaction.working: on|auto` until a verified clear exists.

### Removed

- The four-fetch-per-session cap on chat attachments; `fetch_chat_asset` can show every addressable attachment (32 per conversation) across a session.
- `transports[].liveness` and `classicFallback` are refused at load; migrate `classicFallback: reaction` to `reaction.working: auto` (docs/upgrading.md).

### Fixed

- Codex subscription requests send the prompt cache key as the `session-id` header ChatGPT derives cache affinity from, on the first request and on the credential-refresh resend; previously only the request body carried it, and a request without a key still sends no header.

## [0.46.3] - 2026-10-15

### Fixed

- Compressed HTTP/2 provider responses no longer fail with "response carries bytes after its encoded body" when the server ends the stream with an empty DATA frame.

## [0.46.2] - 2026-10-15

### Changed

- Broker-native HTTP decodes gzip and deflate response bodies before byte limits and the credential echo scan, and refuses any other content encoding; providers receive decoded bodies.
- A storage grant no longer fsyncs the `last-used` marker while holding the namespace observation lock; the marker's mtime is still refreshed.
- Shell capture reduction is bounded by the shell tree's retained-value limit, the same one `jq` and value retention use, instead of the running job's own copy.
- Document that `limits.jobTimeoutMs` is the deadline of each job a turn starts; a job started by a probe or by another job shares its starter's deadline and budgets.
- Clarify required via and agent fields and optional routing fields in the policy README.

### Fixed

- A model script that recurses through `$( )`, `${ }` or compound commands no longer overflows the 2 MiB script thread and aborts `dekopon-gatewayd`; function calls, `$( )`, `${ }` and `if`/`for`/`while`/`case`/`{ }`/`[[ ]]` share one run-time nesting depth, now 32, and a script past it ends with a named error.
- An arithmetic expansion whose operators nest more than 64 deep (`$(( !!!…1 ))`, a long `1+1+…` chain) is a syntax error instead of a stack overflow that aborted the gateway.
- A panicking broker connection now ends only that connection and logs `broker_connection_failed` with `category=task-panicked`, instead of stopping `dekopon-brokerd` for every client.
- Buffered HTTP `send` could return a credential echoed inside a compressed response body past the credential echo scan.

### Security

- wasmtime moves to 49.0.3 for RUSTSEC-2026-0353 through RUSTSEC-2026-0364.
- The memory-optimized Wasmtime build and its `-wasmtime-optimization` images move to the C12 fork rebased onto Wasmtime 49.0.3 (`2c52d870`), so they carry the same fixes.
- rustls moves to 0.23.46 for RUSTSEC-2026-0346, RUSTSEC-2026-0347, RUSTSEC-2026-0348 and RUSTSEC-2026-0349.

## [0.46.1] - 2026-10-13

### Fixed

- A Slack reply line that is only a number followed by `.` or `)` (an answer of `391.`) now renders as that number instead of an empty list item.

## [dekopon-chart-0.33.0] - 2026-10-12

### Changed

- Prepare chart 0.33.0 for core v0.46.0; pin the published image index in a separate reviewed change.

## [0.46.0] - 2026-10-12

### Added

- The next turn after a stopped one carries a one-line gateway notice naming why the previous turn stopped; the model sees it once and it is never stored in history or the journal.
- A session time limit seals the conversation: later turns in that thread are refused with a fixed sentence (outcome `sealed`), and DM, group DM and channel turns start fresh with the old window evicted (reason `sealed`) and recall cut at the seal; with `sessions.journal` the seal is a `<stem>.sealed` sibling file that survives restart until journal retention expires it.

### Changed

- A stopped turn's chat line names its cause: a session time limit, a model timeout, an empty model answer, a step limit or a lost session task each end with a fixed "Stopped: …" sentence; person and operator stops keep the `stopped` template and other failures the `failed` template.
- `gateway_session_failed` carries the model failure category (`deadline-exceeded`, `transport`, `provider`, …) in place of `model`.

### Fixed

- A session's time limit is fixed when its progress surface opens; a later progress start or a steer no longer extends it.

## [dekopon-chart-0.32.1] - 2026-10-12

### Fixed

- The config-check hook's broker check no longer fails on the pod's default /tmp; its init container makes the scratch ancestor sticky before the broker check runs.

## [dekopon-chart-0.32.0] - 2026-10-11

### Changed

- Prepare chart 0.32.0 for core v0.45.0; pin the published image index in a separate reviewed change.

## [0.45.0] - 2026-10-11

### Added

- the guest model proxy records one `model.proxy.call` span per call, naming the VM subject and the jail's `x-dekopon-vm-session`.
- Model exchange spans count SSE events, merged OpenRouter reasoning items and skipped tool items, and name sanitized unrecognized delta keys.

### Changed

- The `script_tool_eval` example scores a directory of tasks over N trials into JSONL rows, through OpenRouter or the Codex client, with receipts and a Rust scorer.

### Fixed

- an empty Codex response is reported as an empty answer instead of a model protocol failure, and an attachment-only final reply succeeds.

## [dekopon-chart-0.31.0] - 2026-10-09

### Added

- chart `configCheck` renders a hook Job that runs `dekopon-brokerd check` and `dekopon-gatewayd check --probe` on candidate ConfigMaps before a sync; a problem fails the hook before anything changes.

### Changed

- Prepare chart 0.31.0 for core v0.44.0; pin the published image index in a separate reviewed change.

## [0.44.0] - 2026-10-09

### Added

- `dekopon-gatewayd check --probe [--against <config>]` sends one capped completion to the vendor of each changed OpenRouter model and reports a refusal with the model, its file, its routes and the vendor's status and body; subscription, anthropic and openaiCompatible models are reported as not probed.

### Changed

- `dekopon-gatewayd check` and `dekopon-brokerd check` keep going past a catalog, route, provider-set or frame-limit failure and report every problem together, naming each stage they could not run.

## [0.43.0] - 2026-10-09

### Added

- Discord transports accept `messageContent: true`, which requests the Message Content intent so a mention of the bot's managed role wakes the bot like a mention of the bot user. A transport Discord refuses the intent to (close 4014) stops at startup with a fatal `disallowed-intents` error.

## [0.42.0] - 2026-10-09

### Added

- The provider testkit Harness supports isolated input asset fixtures, scoped asset grants, streamed HTTPS request capture and broker-owned output asset readback.
- Discord inbound drops log a `gateway.message.dropped` event (INFO for content-withheld, malformed-envelope and conversation-unresolved; DEBUG for message-type, bot-authored and self-authored), and a `content-withheld` drop records `mention.roles` on the event and the `transport.receive` span.

## [dekopon-chart-0.30.0] - 2026-10-08

### Changed

- Prepare chart 0.30.0 for core v0.41.0; pin the published image index in a separate reviewed change.

## [0.41.0] - 2026-10-08

### Added

- An HTTP constraint set's `requestTemplates` pins a capability's requests to the attested conversation: slots `conversation.id`, `conversation.thread`, `conversation.apiChannel` and `transport` are filled by the broker in the request path or query, and a request matching no rule, naming a pinned query key itself or using a key outside `allowed` is denied.
- A templated capability invoked without a chat scope is denied `chat-scope-required`, one whose slot the scope lacks is denied `request-template-slot-absent`, and neither is listed to a session that would be denied.

### Changed

- `BrokerProviderRegistry::invoke_with_storage` takes the invocation's `ChatSlotValues` before its assets.

### Fixed

- dekopon-brokerd exits non-zero when its shutdown drain finishes after the shutdown deadline, instead of depending on task scheduling order.

## [dekopon-chart-0.29.0] - 2026-10-08

### Changed

- Prepare chart 0.29.0 for core v0.40.0; pin the published image index in a separate reviewed change.

## [0.40.0] - 2026-10-08

### Added

- An agent-scope storage constraint accepts optional `namespace: <provider id>` in broker configuration, so two providers share one agent store; absent keeps each provider's own directory.

## [dekopon-chart-0.28.0] - 2026-10-08

### Changed

- Prepare chart 0.28.0 for core v0.39.0; pin the published image index in a separate reviewed change.

## [0.39.0] - 2026-10-08

### Added

- On a `recall: platform` route, a mention that finds the conversation's window in memory first reads the messages posted since the window last looked, so an unaddressed message or photo between mentions reaches the next turn once.
- `gateway_recalled` (info) records each successful recall with `source`, `messages` and `delta`.

### Changed

- Platform-recalled messages are labelled with the author's broker principal (`[gateway: chat history, from simon]`); an unmapped author keeps the service id on private routes and is `unmapped participant` on `sharedConversation` routes.

## [dekopon-chart-0.27.0] - 2026-10-08

### Changed

- Prepare chart 0.27.0 for core v0.38.0; pin the published image index in a separate reviewed change.

## [0.38.0] - 2026-10-08

### Added

- `provider::endpoint::Base` in `dekopon-provider-sdk`, a validated base URL for a provider's vendor default and the owner's `providerSettings.<id>.baseUrl` override.
- `Native::settings` and `Run::settings` in `dekopon-provider-sdk-testkit` supply a provider's settings JSON to a test call.

### Changed

- `Settings<T>` parses `{}` when a provider has no `providerSettings` entry, so all-optional settings no longer fail with `invalid-settings`; a required field still does.

## [dekopon-chart-0.26.0] - 2026-10-08

### Fixed

- The chart's default broker memory limit is 2Gi, covering python's ~1.7 GB cold compile in the sync Job and precompile init container, and the default image.tag is empty so it follows appVersion instead of naming v0.33.0.

### Changed

- Prepare chart 0.26.0 for core v0.37.0; pin the published image index in a separate reviewed change.

## [0.37.0] - 2026-10-08

### Added

- The broker's `capabilities` answer carries `principal`, the attested subject's broker principal, for display only; broker, gateway and console upgrade together.
- `prompt.script` records `tool_call.ignored_arguments`, the names of arguments a `bash` call sent beside `command`.
- A `script_tool_eval` example runs one prompt through the loop against a real shell with canned command words and writes a JSON transcript for prompt evals.

### Changed

- A `sharedConversation` turn is labelled `[gateway: authenticated participant: <principal>]` with the sender's broker principal name, or `[gateway: unmapped participant]`, instead of the platform subject id.
- Chat files are named `chat-asset:N` everywhere the model reads them, and `fetch_chat_asset` accepts `"chat-asset:N"` as its id.
- Conversation history records a turn without the attachment inventory note, keeping one `[gateway: attached chat-asset:N — name]` line per file that arrived with it and the shared-scope participant label.
- `inspect_agent_config` is offered only on a route that writes `inspectAgentConfig: true`; the default is now false.
- A provider's `--help` page shared by several command words is sent once in the bash tool description, naming every word.
- The gateway closes the system text with the route's limits, `[gateway: N steps, M capability calls and W minutes per message.]`, and sends the image-type note only on WhatsApp and Telegram.
- Shorter descriptions for `suggest_improvement`, `read_skill`, `wake`, `decline_chat_reply` and `inspect_agent_config`, the skills listing, the chat-memory note and the shell's pattern refusals.
- docs/security-model.md and docs/architecture.md link the broker host's import list in docs/design.md instead of repeating a partial copy.
- docs/design.md records that host imports exist only for what a sandbox cannot have by construction and lists the broker host's real imports.
- The `bash` tool's argument is `command` (was `script`); the rejection error type is `missing-command`.
- The bash tool description is a short rules list (about 255 words, from about 1,400); the shell's own errors teach what was prose.
- A model's first unknown-tool or malformed bash call is answered with the tool shape instead of ending the session; the second still ends it.

### Fixed

- Show models the bash tool argument shape in its shared description.

## [dekopon-chart-0.25.0] - 2026-10-07

### Changed

- Prepare chart 0.25.0 for core v0.36.0; pin the published image index in a separate reviewed change.

## [0.36.0] - 2026-10-07

### Added

- Report storage namespace capacity at startup and on slot refusal.

### Changed

- Append matched CLI help to SDK clap usage errors without changing provider contracts.
- Keep implicit clap help singular and log a short console-scope refusal reason.
- Refuse authenticated console real-conversation claims before policy and storage; preserve synthetic smoke sessions.
- Refuse console real scopes before subject lookup with the same remedy for mapped and unmapped subjects.
- Release storage quota lock before reporting namespace-slot exhaustion.
- Select matched CLI help after short options with attached values in provider usage errors.
- dekopon-brokerd drains and exits for a restart when its providers.lock.yaml changes, and fails closed when the lock stays unreadable.
- dekopon-brokerd removes its socket the moment shutdown starts, and one shutdown grace now bounds the connection drain, the storage sweep and the telemetry flush.
- Gateway turns, jobs and probes retry a missing or refusing broker socket until their broker I/O timeout, never after a request was sent.

## [dekopon-chart-0.24.0] - 2026-10-06

### Changed

- Prepare chart 0.24.0 for core v0.35.0; the image index digest is pinned separately after publication.

## [0.35.0] - 2026-10-06

### Added

- The broker accepts the reserved `console-smoke` chat claim and replaces its conversation with a broker-derived id per boot, peer, subject and agent, so an operator console can record and read one synthetic chat-memory conversation that cannot address a real one.
- Opt-in pinned memory-optimized Wasmtime builds and independently published wasmtime-optimization Linux images.
- Reproducible locked builds for the opt-in optimized Wasmtime variant.

### Changed

- A chat claim on transport `console-smoke` other than its fixed literal is refused with `console-smoke-claim-denied`.
- A delivered turn whose delivery identity does not match the attested scope is now a denied `invalid-turn` from the broker instead of an `invalid-request` frame error from dekopon-brokerd.
- Link coding-agent guidance to the memory-optimized Wasmtime build.

## [dekopon-chart-0.23.0] - 2026-10-05

### Changed

- Rename the chart's gateway config defaults, CLI and example principal for dekopon-gatewayd; release the chart with the reviewed v0.34.0 image index digest pin.

## [0.34.0] - 2026-10-05

### Changed

- Rename the chat gateway daemon to dekopon-gatewayd. This breaks the old binary, crate, config apiVersion, environment variable and deployment-config names; update gateway configuration when upgrading.

## [dekopon-chart-0.22.0] - 2026-10-04

### Changed

- Prepare chart 0.22.0 for application v0.33.0; replace the temporary v0.32.0 image digest with the published v0.33.0 index digest in a reviewed digest-only PR before tagging.

## [0.33.0] - 2026-10-04

### Added

- A provider can run a child shell script through `dekopon:spawn/run@0.1.0`; the broker sends the gateway an `Upcall` frame with the child's stream descriptors and hands the gateway's `UpcallResult` status and stderr to the waiting provider, discarding unread child output first.
- Bound child stdin fixture capture while draining the remaining input.
- Check that a refused child import leaves the broker host usable.
- Client-side capacity-refusal integration witness.
- Declare the spawn import contract and refuse unsolicited child frames with owned descriptors.
- Exercise reader-backed child stdin across native and component harnesses.
- Gateway child-upcall integration witnesses for nested input, cancellation and broker policy.
- Real-broker nested probe refusal and bounded panic cleanup witnesses.
- Verify reader child stdin in both harness modes.
- `Run::child`, `Native::child` and `ChildScript`/`ChildRun`/`ChildInput` child-script evidence in dekopon-provider-sdk-testkit.
- `dekopon:spawn@0.1.0` WIT package for child shell scripts, built and published by the WIT package workflow; broker hosts link it.
- Broker protocol `Upcall` and `UpcallResult` frames with a strict descriptor rule.
- Native `Spawn` through `Port::spawn` (`NativeChild`, `NativeChildStdin`) in dekopon-provider-sdk.
- Provider SDK `Spawn` need with `Child`, `ChildStdin`, `Exit` and `SpawnError`; `ImportSet` is now `u16` with `ImportSet::SPAWN`.
- Provider child scripts (dekopon:spawn) run by the gateway on the caller's leg, tree, budget and trace.

### Changed

- A broker at its connection limit answers with a `capacity-exhausted` error frame instead of closing the connection silently.
- Broker connection-limit refusals and child conversation failures are documented with their bounded wire and telemetry behavior.
- Clarified the broker-only parked-read behavior pending gateway integration.
- Document child stdin, output and status semantics across protocol, SDK and security guides.
- Document nesting upgrade and historical provider compatibility precisely.
- Document the HTTP 1.1-only broker import boundary.
- Document the v0.33 nesting upgrade order and child stream limits.
- HTTP providers use the immutable client@1.1.0 buffered send and asset-backed stream contract.
- Native child fixtures refuse unused scripts like the component harness.
- Verify nested job and watch-probe invocations terminate at their shared tree deadline.
- `CapabilityInvoker::invoke` takes the script's `&TreeContext`; `TreeContext::limits` returns its limits.
- The gateway no longer times out an invocation parked on a child script or stdio; only a frame body is timed once it starts arriving.
- Bring the provider docs to the stdio SDK and name the provider world imports.

### Removed

- HTTP client@1.0.0 and client@1.2.0 broker linking and open/splice operations.
- The unused HTTP WIT stdio dependency mirror.

## [dekopon-chart-0.21.1] - 2026-10-04

### Fixed

- The provider sync Job uses `broker.resources` instead of a hard-coded 1 GiB limit, so large components compile.

## [dekopon-chart-0.21.0] - 2026-10-03

### Added

- Run `dekopon-brokerd provider precompile` as an init container before the broker when `broker.providerSet.enabled` is true; it uses the broker image, UID, resource limits and only the provider-set subPath.

### Changed

- Deploy application v0.32.0; the default image renders `ghcr.io/dekopon-agents/dekopon:v0.32.0` by tag, and the v0.31.0 index digest pin is removed. Chart 0.21.0 and the v0.32.0 image move together.

## [0.32.0] - 2026-10-03

### Added

- `dekopon:clock/monotonic@1.1.0` gives providers real elapsed nanoseconds during invoke.
- `dekopon:random/source@0.1.0` gives providers OS entropy during invoke, at most 4096 bytes a call.
- `dekopon-provider-sdk` adds `now_nanos()` and `random::fill()`, with test-kit `ImportSet::MONOTONIC` and `ImportSet::RANDOM`.
- `dekopon-brokerd provider precompile` compiles every locked component into the cwasm cache, repairs faulty entries and prunes other engine generations.

### Changed

- **Breaking:** with a cwasm cache the broker only reads compiled artifacts; a missing one refuses startup with `CompiledArtifactMissing` instead of compiling in the long-lived process. Run `provider precompile` before startup or set `compileOnLoad: true`; see [upgrading](docs/upgrading.md#managed-provider-precompile-0320).
- `provider sync` publishes the components it compiles into the cwasm cache.
- cwasm cache errors name the index or object path they failed on.
- `dekopon:clock` is 1.1.0; the broker links only 1.1.0 and still loads providers built against `wall@1.0.0`.
- `dekopon-provider-sdk` `Random::fill` is infallible; a refused or failed entropy read ends the invocation.
- The broker no longer records a trace event for each successful clock or entropy read; refusals and failures are still recorded.

### Security

- Wasmtime 49.0.2 addresses RUSTSEC-2026-0327 and the 49.0.1 advisories.

## [dekopon-chart-0.20.0] - 2026-10-03

### Changed

- Deploy application v0.31.0 and pin the default image to its published multi-platform index digest.
- Consolidate native Mac and Kubernetes installation guides under docs with a read-only local walkthrough; retain the packaged chart README pointer.

### Removed

- Remove the stale baked-gh provider reference from the PR summarizer/linter example; application images no longer bundle that out-of-tree provider.

## [0.31.0] - 2026-10-03

### Added

- `dekopon-model-token-governor` adds per-agent fixed, rolling, session and credit token budgets; `dekopond` can refuse over-budget calls and restore windows at boot from OpenObserve or Quickwit.
- Guest model proxy supports bounded request handling and upstream usage metering without moving broker authority to the gateway (core side, #431).
- Provider SDK and real-component testkit expose typed provider, capability and conformance APIs, including bounded HTTP and clock imports and stdout-close checks (#439).
- `dekopon:http@1.2.0` streams HTTP response bodies through `open` and broker-side `splice` with credential scanning.

### Changed

- **Breaking:** `dekopon:provider@0.4.0` uses `dekopon:stdio@0.1.0` streams for stdin/stdout, returns an exit status instead of a buffered value, and removes the `provider-commands` world. Old 0.3.0 components are refused at load.
- Provider pipeline stages stream through bounded pipes; a downstream close gives status 141. Stderr and byte accounting are bounded, with typed failure codes preserved.
- Checked probes and host tests use the typed SDK and current stdio, HTTP, clock, storage and asset imports; the raw legacy memory-chat fixture remains a refusal test, not a supported provider.
- WIT package publication runs on core release tags, not on pushes to main.

### Removed

- Core images and CLI archives no longer bundle out-of-tree providers built for the previous provider contract; Homebrew no longer installs the legacy JSONPlaceholder example.

### Fixed

- The provider testkit accepts HTTP-only components without an asset import, and the downstream-close test forces backpressure (#439).
- Meter restore ignores history rows outside its window so a corrupt bucket time cannot freeze the budget clock.

### Security

- Wasmtime 48.0.5 addresses RUSTSEC-2026-0327.

## [0.30.0] - 2026-10-01

### Added

- Shell scripts accept `cmd &` and `$!`: a statement followed by `&` starts as a background job
  when the gateway gives the script job control, and otherwise fails with exit 1 naming
  `limits.jobTimeoutMs`. See [upgrading](docs/upgrading.md#background-jobs-0300).
- dekopond runs `cmd &` as a background job that outlives the script and the turn on routes that
  set `limits.jobTimeoutMs`, bounded by the new `sessions.maxJobs` (default 2); jobs are lost at
  restart.
- Manage detached shell jobs with `jobs`, `wait` and `kill`; stop requests also cancel owned jobs.
- Finished detached jobs notify their originating chat with bounded output on routes that enable
  jobs.
- Record detached job starts, outcomes and notice delivery in correlated telemetry.
- The broker protocol's chat-scope trigger gains the value `job`.

### Changed

- Explain detached job control, deadlines, delivery and attachment limits in the bash tool and
  gateway documentation.
- Locks use parking_lot; a panic while holding a lock no longer poisons it for later callers.

## [dekopon-chart-0.19.0] - 2026-10-01

### Added

- Materialize operator skill directories from a ConfigMap for gateway and console catalogs.
  `gateway.skills.configMap` and `items` map keys to nested paths at `paths.skillsDir`
  (default `/etc/dekopon-skills`). The init container copies regular files into a bounded
  memory-backed volume; runtime readers mount it read-only and the broker receives no mount.
  Native symlink checks remain unchanged. External skill updates require a pod rollout.

## [0.29.0] - 2026-09-30

### Added

- Stream `head` and `tail` line selections through bounded shell pipes. Both are now reserved
  command words. See [upgrading](docs/upgrading.md#the-shell-speaks-bytes-0290).

### Changed

- **Breaking:** pipeline stages exchange bytes: a command's output reaches the next stage with its
  trailing newline, so `echo hi | wc -c` is 3 and a provider stage receives `hi\n`.
- **Breaking:** piped input is consumed once: `echo x | { cat; cat; }` prints `x` once, and
  `echo '' | read x` reads one empty line and succeeds.
- **Breaking:** `jq` accepts only JSON input, streams separate compact JSON results, quotes strings
  unless `-r` is set, and supports `-n` and budgeted `-s`.
- **Breaking:** `sort`, `uniq`, `grep`, `sed`, `cut` and `cat` of buffers produce newline-joined
  text instead of a list, and `xargs` no longer expands a JSON array into arguments.
- **Breaking:** `CapabilityInvoker` requires `Send + Sync` and consumes an owned `CommandProposal`
  carrying its command report.
- **Breaking:** `x=$(...)` parses its capture as JSON only when the trimmed text starts with `{` or
  `[`; scalars, numbers and `jobId`s included, stay exact text.
- **Breaking:** unquoted `$(...)` splits on newlines only, never on spaces, and command substitution
  strips trailing LF bytes.
- A provider command no longer inherits an enclosing compound's piped input; it reads only its own
  pipe or here-doc.
- Shell builtin input flows exclusively through byte streams while providers continue receiving
  drained text.
- Shell `base64` streams binary bytes between pipeline stages.
- Shell `grep` and `sed` stream lines through bounded pipes with per-chunk resource checks.
- Shell `cut`, `uniq`, `wc` and `sort` process pipe bytes with bounded retained state.
- Shell `xargs` streams each item through its stage, and non-final compound and function stages
  isolate their scope.
- Shell named buffers concatenate exact bytes and pipeline diagnostics follow stage order.
- Shell streaming redirects and captures preserve binary output and enforce shared retained-byte
  accounting.
- Shell interpreters in one tree share step and retained-value budgets, with retained charges
  refunded on replacement or drop.
- Shell command telemetry identifies pipeline stages, their byte counts and close reasons.
- The script tool describes byte pipes, isolated non-final stages and streaming builtins.

### Fixed

- Bound retained line input and pending model output while preserving redirected function output.

## [0.28.1] - 2026-09-29

### Fixed

- Reuse verified compiled objects when an index miss finds an existing artifact instead of failing
  broker startup. 0.28.0 exited on boot with `failed to persist temporary file: File exists` after
  an engine-key change; swap the binary, no cache cleanup needed. See
  [upgrading](docs/upgrading.md#compiled-cache-survives-an-engine-key-change-0281).
- A compiled object the broker cannot stat stops the load and names its path instead of being
  treated as absent.

## [0.28.0] - 2026-09-29

### Added

- Broker-private `oauth2Refresh` secret sources resolve an access token from a 0600 record and
  refresh it under a file lock when it expires. Upgrade the broker before any secret map uses the
  kind, which 0.27.0 refuses. See [upgrading](docs/upgrading.md#guest-memory-charged-on-growth-oauth2refresh-0280).

### Changed

- The broker charges guest memory against `hostLimits.maxTotalMemoryBytes` as each store grows
  instead of reserving every store's maximum up front; a refused grow fails the invocation with
  `host-memory-budget`.
- **Breaking:** the `provider.memory` log record is replaced by `memory.store` and
  `memory.refused` on the `memory` target.
- A cancelled turn stops its running script at the next step, and `sleep` wakes within a second
  to notice; the script's deadline and capability-call budget are shared by everything the script
  runs.

### Fixed

- A `jq` filter that allocates without bound, such as `[range(0;1000000000)]`, no longer kills
  the gateway: each `jq` stage runs in a worker process with an address-space limit, killed at the
  script's deadline or when its turn is cancelled.

### Security

- wasmtime moves to 48.0.3 for RUSTSEC-2026-0315 and RUSTSEC-2026-0316.

## [dekopon-chart-0.18.0] - 2026-09-29

### Changed

- Default application version is now 0.28.0.

### Fixed

- The chart refuses to render when a daemon's config comes from `configDirectory` and
  `drainBudget.assumed<Daemon>ShutdownGraceMs` is unset, instead of assuming 120000 ms.

## [0.27.0] - 2026-09-28

### Added

- Broker-private `kubernetesTokenRequest` secret sources mint fixed-audience ServiceAccount
  bearer tokens per authorized invocation using live projected API bootstrap credentials and a
  configured cluster CA. Upgrade the broker before activating this source kind in the private
  map; 0.26.0 refuses it. See [upgrading](docs/upgrading.md#kubernetes-tokenrequest-secret-source-0270).
- `examples/catalog/skills/learned-skills`, a catalog skill that lets an agent with an
  agent-scoped `turso` grant keep and reuse skills it writes itself. See
  [skills the agent writes](docs/improvement.md#skills-the-agent-writes).

## [0.26.0] - 2026-09-27

### Added

- Every shell builtin answers `--help` when it is the script's literal, unexpanded only argument,
  naming the flags it accepts; `unsupported_flag` refusals append the same accepted subset.
- **Breaking:** each reachable provider command word's `--help` page is rendered once at broker
  load and baked into the `bash` tool description, capped at about 2 KiB per word, with no
  per-session round trip or liveness flash. The pages ride a new `command_word_help` field on the
  `Capabilities` frame, which a previous-release `dekopond` refuses; roll `dekopon-brokerd` and
  `dekopond` together.
- `suggest_improvement`'s `category` gains `efficiency`, for a note about an awkward path a session
  took even after succeeding: a workaround it built, a retry loop, a multi-step dance one
  capability or command word would have collapsed, or output it reshaped by hand every time.
- `accounting.model.turn` carries an `agent` field, the calling agent's catalog ID, when the
  embedder supplied one; `dekopond` always does, turning a `trace_id` join against
  `gateway.session` into a plain filter for per-agent accounting (#248).

### Changed

- **Breaking:** `sessions.journal.maxBytes` is removed and refused. Journal files not written for
  longer than the longest journal route `forgetAfterMs` are deleted at startup and on recall.
- **Breaking:** each journal line carries the conversation's whole attachment inventory and next
  asset number, and compaction reads the whole file. Files from earlier releases are deleted on
  first recall.
- Journal lines no longer cap the encoded user text at 64 KiB.
- **Breaking:** the `storage.maxPendingTransactions` limit is renamed `maxActiveInvocations`; the
  old key is refused.
- Chat-memory recording no longer deduplicates; a redelivered record appends a second turn.

### Removed

- **Breaking:** the unused durable-files lock ladder (`lock-level`, `file.lock`, `file.unlock`,
  `file.check-reserved-lock`) leaves `dekopon:storage`, now `0.1.1`, the host and
  `dekopon-provider-storage`. The patch bump bends semver on purpose: Wasmtime still links `0.1.0`
  guests that never imported the ladder, such as memory-chat. A component importing it is refused
  at load; upgrade turso-sql to 0.5.0 first.
- **Breaking:** `chatMemory.maxDedupRecords` and `chatMemory.maxDedupBytes` are removed and
  refused; memory-chat must be 0.5.0 or later, upgraded in the same restart as the broker.
- **Breaking:** the route-level `improvementSuggestions` flag; `suggest_improvement` is always
  offered, model-authored notes go to telemetry like every other record
  ([goal 2](docs/design.md#constitution)), and `RouteConfig` refuses the key outright rather than
  silently ignoring it.
- **Breaking:** `dekopon-model`'s `InferenceError::Unsupported` and `UnsupportedFeature` are gone
  now that nothing constructs them; a pre-1.0 break to `dekopon-model`'s public error API.
- **Breaking:** Slack no longer streams the answer: `liveness.stream: true` is refused on every
  `slackSocketMode` transport (top level and per conversation kind), and the
  `chat.startStream`/`appendStream`/`stopStream` path is gone from the Slack driver. Progress on
  Slack now shows through the progress message or, on Agent installations, `liveness.statusText`;
  other transports keep streaming unchanged.
- **Breaking:** the WhatsApp `ClaimedIds` dedup ring is gone. Exactly-once delivery is not a goal;
  WhatsApp's HTTP 200 already returns before the turn starts, so Meta only retries a delivery whose
  200 was lost in the network. A retried delivery joins an in-flight turn as a steer, or starts a
  fresh turn and gets a second reply once the original has completed. The Discord `SeenIds` ring is
  also gone, but Discord's own gateway resume sequence-number tracking already prevented a resumed
  connection from replaying an event the client had already received, so this is a redundant-code
  removal with no behavior change. The Slack dedup ring is unchanged.
- `dedup-conflict` and `dedup-capacity` are no longer distinct chat-memory failure
  classifications in `record_delivered_turn`'s routed error and telemetry category; both now
  classify as the generic `provider-failure`.

### Fixed

- A journaled answer whose escaped JSON exceeded the compaction read limit no longer drops the
  photos and asset counter recorded before it (#358).
- OpenAI and OpenRouter chat completion parsing skips a tool item whose `type` is not
  `function` instead of failing the whole turn, so an answer beside an additive tool type still
  reaches the caller.
- A finished run's terminal cleanup no longer overwrites the next turn's Working status: cleanup
  now runs to completion, including the native Idle write, before the acknowledgment that lets the
  same thread's next turn start.
- Shell `jq` builtin parses a piped string as its JSON object or array before filtering, keeping
  a string that holds a scalar or non-JSON text as a string. Fixes the common
  `result=$(cmd); echo "$result" | jq` shape, where `echo "$result"` stringifies the captured
  object into display text and `jq` previously indexed that text as a string rather than parsing
  it back ([#279](https://github.com/dekopon-agents/dekopon/issues/279)).

## [dekopon-chart-0.17.0] - 2026-09-27

### Added

- Optional `broker.providerSync` hook Job runs `dekopon-brokerd provider sync` into the
  `broker.providerSet` directory from a ConfigMap's `providers.yaml`, using the Deployment's image.
  Its hook annotations are replaceable; Argo CD needs `Sync` in an early wave, not Helm's
  pre-install/pre-upgrade.

### Changed

- Default application version is now 0.26.0.

## [0.25.0] - 2026-09-27

### Added

- Provider storage supports private-conversation, shared-conversation and agent scopes, with
  optional idle retention based on a broker-owned last-used marker. The broker sweeps expired
  resources at startup and every 12 hours, skipping active leases and retaining data by default.
- Opt-in Slack Agent `liveness.statusText` shows progress notes on the thread status line, with
  conversation-kind overrides, existing keep-alive/coalescing bounds and terminal cleanup.
- Shell `progress "text" [--eta S]` builtin for optional invoker notes, silent without a note sink.
- Opt-in route `progressNotes` enables cleaned, bounded progress notes and `gateway.progress`
  note telemetry, with per-script and per-session caps.
- Progress-note rendering on the existing progress message, with `note`/`noteEta` templates,
  literal note insertion, keep-alive staleness and progress-only link-preview suppression.

### Changed

- Storage constraints replace `namespace: chat` with `scope: private-conversation`; shared scopes
  keep stable data across authorized callers without sharing gateway conversation history.
- `progress` is a reserved command word; a provider declaring it is refused at load.

## [dekopon-chart-0.16.0] - 2026-09-27

### Changed

- Default application version is now 0.25.0.

## [0.24.0] - 2026-09-26

### Added

- Same-sender messages and photos steer a running chat turn with per-route `steering: abort`
  (default) or `boundary`. Model-only interruptions do not spend a completed model step or cancel
  tool, script or provider work. After eight interrupt requests in a run, steers wait for the next
  boundary. Other senders and wakes queue follow-ups under their own broker legs.
- Best-effort 👀 acknowledgments for accepted steers and queued non-wake messages with liveness
  targets, plus admission telemetry distinguishing queueing from bounded refusals.

### Changed

- Busy replies now mean process-wide saturation for a new conversation or a full eight-item
  conversation mailbox. `sessions.replyOnBusy` remains; collected batches are eligible for a busy
  reply regardless, subject to the bounded refusal-reply capacity and transport delivery.
- Photos arriving during their sender's turn use ordinary steering and the running asset access.
  Consumed steer text joins history and delivered-turn memory without changing the journal format.
  An oversized newest history turn keeps a marked user prefix when its intact answer and marker
  fit the byte window.

### Fixed

- A retained chat asset no longer holds the `gateway.session` span that spooled it. The span, with
  `gateway.message` and `transport.receive` above it, closed only when retention dropped the asset:
  exported hours late, or never when the process exited first. `asset.spool` read and cleanup spans
  now parent to the span active where they run.

### Removed

- The separate late-photo intake, retained/expired/refused paths and completion notices.

## [dekopon-chart-0.15.0] - 2026-09-26

### Changed

- Default application version is now 0.24.0.

## [0.23.0] - 2026-09-26

### Added

- Private `kubernetesProjection` secret sources accept `declaredOrigin: serviceAccountToken`
  without a non-secret acknowledgement and read the current kubelet-projected token per invocation.
- HTTP constraint sets accept `propagateTrace: true` to send a broker-owned W3C `traceparent`
  to first-party destinations inside the operator's trust boundary. Buffered and streaming
  requests parent downstream work on the HTTP egress span without charging guest byte budgets.

### Changed

- `dekopon-telemetry`'s exporter stack (OTLP, tonic, the OpenTelemetry SDK, the log bridge and the
  blocking reqwest client) sits behind a new default-off `exporter` feature that `dekopond` and
  `dekopon-brokerd` enable. `dekopon-http-host`, and through it `dekopon-broker-host` and the
  provider SDK testkit, now link only the trace-context surface. Embedders that call the install API must enable
  `exporter` when re-pinning (see `docs/upgrading.md`).
- Provider-supplied `traceparent` and `tracestate` request headers are refused with `InvalidHeader`
  on every HTTP grant, including grants that do not opt into trace propagation.

## [dekopon-chart-0.14.0] - 2026-09-26

### Added

- Optional `serviceAccount.create`, `serviceAccount.name`, and `serviceAccount.annotations`
  select or create the pod's ServiceAccount while keeping automatic token mounting disabled.
- Projected ServiceAccount token examples use the existing broker-only `secretSourceVolumes`
  mounts to preserve live token rotation without exposing tokens to the gateway.

### Changed

- Default application version is now 0.23.0.

## [0.22.0] - 2026-09-25

### Added

- `dekopon-brokerd check <config> [--provider-set <providers.yaml> --store <dir>]` and
  `dekopond check <config> [--catalog <path>]` run each daemon's startup validation offline and
  report every problem at once as a table or JSON, without binding sockets, reading credentials or
  secrets, or requiring runtime paths to exist.
- Cedar groups: a principal's `groups` make it a member of `Dekopon::Group::"<group>"`, so one
  statement written `principal in Dekopon::Group::"family"` grants every member. A policy naming a
  group nobody belongs to refuses startup. The policy digest covers membership.
- Action groups: `Dekopon::Action::"<provider>:*"` holds every capability a provider declares and
  `"<provider>:read-only"` its read-only ones. A capability a provider upgrade adds still has no
  constraint set until it is listed under the provider's `capabilities`, so a `:*` grant reaches
  nothing new without an owner edit.
- Persistent routes rebuild a window that is not in memory from `memory.recall`: `journal` (a
  gateway-owned JSONL transcript under `sessions.journal`, bounded by `forgetAfterMs` and a
  whole-directory `maxBytes`) or `platform` (Slack and Discord message history). Idle expiry and
  restarts no longer mean forgetting, and recalled windows keep their `Chat Asset #N` attachments.
  `gateway.session` records `conversation.recall_source`, `.recalled_turns` and `.carried_assets`.
- The classic Slack manifest requests `channels:history`, `groups:history` and `mpim:history` for
  platform recall; reinstall the app to grant them.
- Wakes. A route with `wakes: true` and a `sessions.wakes` store offers the `wake` tool: the agent
  can come back to the same conversation, as the same person, after a delay, or when a watch
  probe (a shell script run with no model, `$PREV` holding its last output) exits 0. Probe legs
  attest `trigger: probe` and are refused every capability that writes (`probe-write`).
- Chat scopes carry a required `trigger` (`message`, `wake`, `probe`), readable by owner Cedar
  policy as `context.trigger`. The gateway and broker must be upgraded together.
- A directory given as dekopond's config path is read as `*.yaml` fragments: `transports`, `models`
  and `routes` concatenate, every other key is set once, and a route must sit in the fragment that
  defines its transport.
- A directory given as the broker's config path is read as flat `*.yaml` fragments plus `*.cedar`
  policy files. `principals`, `agents`, `capabilities` and `providerSettings` union by name,
  `identities` and `providers` concatenate, every other key is set by one fragment, and every
  collision refuses startup listing each key with its files. `policiesPath` is not allowed there.

### Changed

- **Breaking:** `credentialByAgent` is gone. A constraint set names one `credential`; top-level
  `agents.<agent>.credentials` rebinds that name per acting agent
  (`agents: { nestedset-github: { credentials: { github-pat: github-pat-scientist-hq } } }`), and
  every rebinding's destinations are proved against each set that names the credential.
- **Breaking:** `constraintSets` is replaced by per-provider `capabilities` blocks:
  `capabilities.<provider>` carries a `credential` and `constraints` that each capability listed
  under its `capabilities` inherits, and an entry overrides a field whole (lists replace, never
  append). `effect` and `risk` are read from the provider manifest. Only listed capabilities run.
- **Breaking:** agent specs lose `capabilities`, `providers` and `policyProfile`, which granted and
  checked nothing; they are now unknown fields. `instructionsFile` reads an agent's instructions
  from a file, and a catalog path may name a directory of `*.yaml` files.
- **Breaking:** every Cedar statement needs an `@id`.
- **Breaking:** `brokerPrincipal` and `policyRevision` are gone. Receipts and audit records carry
  the policy digest as the revision and `dekopon-broker` as the authorizing principal. An
  identity's `actor` defaults to the service actor of its own principal.
- **Breaking:** a route without `memory:` is `persistent` with the default window (15 minutes,
  12 turns, 64 KiB, private). Write `memory: { mode: oneShot }` to keep a route stateless. The
  retired route `match:` and memory-under-`conversation:` refusals are gone with the fields.
- **Breaking:** `chatScopes` is deleted. A chat scope a gateway attests binds Cedar's `transport`
  and `conversation` once it is canonical for the sender's service; narrowing by channel or
  conversation is written in policy. An attestor without `namespaces` speaks for exactly the
  mapped subjects.
- **Breaking:** Cedar's `via` and `agent` context attributes are required, so policies read them
  without `context has` guards. A direct peer (no attestation) is granted no capability.
- **Breaking:** `identityMappings` is replaced by `principals`, keyed by principal, each with
  `subjects` and optional `groups`. Rewrite `- { subject: S, principal: P }` entries as
  `P: { subjects: [S] }`; a subject named under two principals refuses startup listing every one.
- `serverLimits.maxFrameBytes` defaults to the smallest frame that fits the largest configured
  input, output or chat-memory result plus overhead, so it no longer has to be raised by hand when
  `hostLimits` grow. `shutdownGraceMs` stays explicit because the chart sizes the pod's
  termination grace from it.

## [dekopon-chart-0.13.0] - 2026-09-25

### Added

- `broker.configDirectory.configMap` copies every `*.yaml` and `*.cedar` key of a ConfigMap into
  `<paths.configDir>/broker.d` as 65532-owned 0600 files and starts the broker with `--config` on
  that directory; `broker.config` and `broker.policies` must be empty. With
  `broker.configDirectory.peers` (default on) the chart also renders `peers.yaml` there, mapping
  the broker's own UID, the gateway's 65533 (attestor) and the console's 65535 (attestor scoped
  to `console.subject`).
- `gateway.configDirectory.configMap` does the same for dekopond's `*.yaml` fragments in
  `dekopond.d`, owned by 65533; `gateway.config` must be empty.
- `gateway.catalog.existingConfigMapKey: ""` mounts the whole ConfigMap as an `agents.d` directory.
- `gateway.wakes` mounts a gateway-owned 0700 directory on the state claim for dekopond's wake
  store, beside the journal and refused if it shares the journal's subdir or mount path (the
  journal adopts every `*.jsonl` in its directory). Off by default; name a file under its
  `mountPath` in `sessions.wakes.path`.

### Changed

- **Breaking:** the default `broker.config.inline` drops `brokerPrincipal` and `policyRevision`,
  which the broker no longer accepts.

## [dekopon-chart-0.12.0] - 2026-09-24

### Added

- `console.enabled` adds an idle `dekopon-console` container (UID 65535, IPC group only, no
  credentials) for `kubectl exec -it … -c console -- dekopon-console`. Its environment names the
  broker socket, broker UID 65532, the gateway catalog and optional `console.subject`; the broker
  config must map UID 65535 with an attestor grant for that subject. Needs `gateway.enabled` and
  `console.image.tag` or `.digest`.
- `gateway.journal` mounts a gateway-owned directory of the state claim for `sessions.journal`.

## [0.21.0] - 2026-09-24

### Added

- `dekopond` and `dekopon-brokerd` OTLP exporters trust the extra PEM roots named by the standard
  `OTEL_EXPORTER_OTLP_CERTIFICATE`, beside WebPKI, on both transports; an unreadable or
  certificate-less file refuses startup.

### Changed

- A ChatGPT refresh that cannot take its cross-process lock now fails with `LockAuth` instead of
  rotating uncoordinated, and `dekopond` shares one credential per auth file across models.
- Busy, refusal and stopped replies share a bounded budget sized like `sessions.maxConcurrent`; a
  reply that finds it full is skipped with a `gateway_refusal_reply_skipped` event.
- Storage grants wait on one `lockTimeoutMs` deadline across the namespace housekeeping lock and
  the base lease, rather than one timeout per wait.
- Attachment downloads have a 60 s end-to-end deadline, and a stalled one no longer blocks other
  conversations' attachment reads.
- The local development transport bounds its queues and stops answering a caller that stops
  reading.
- `clippy.toml` bans raw task, thread and unbounded-queue constructors and `Condvar`; production
  uses carry a site `#[expect]` naming owner and bound; two remain (the jq worker thread and the
  progress policy task). `AGENTS.md` gains a Concurrency section.
- `dekopon-process` joins its node in a `JoinSet` and no longer detaches a supervisor; dropping
  `ProcessRun::execute` aborts the node. `execute` loses its `on_unobserved` argument, and
  `dekopon-agent`'s `report_unobserved_command_run` and the `agent.command.unobserved` record are
  removed: the one caller runs `execute` to completion, so they never fired.

### Fixed

- `jq halt`, `halt(n)` and `halt_error` exited `dekopond`; they now fail the command.
- The jq abandoned-worker count could wrap below zero when a worker finished between its
  abandonment being published and charged.

## [dekopon-chart-0.11.0] - 2026-09-24

### Added

- `otlp.caBundle` (`configMap`, `key`) mounts that bundle into both daemons and sets
  `OTEL_EXPORTER_OTLP_CERTIFICATE`; it needs application 0.21.0.

### Changed

- Default application version is now 0.21.0.

## [0.20.0] - 2026-09-23

### Added

- Broker-owned, invoke-only per-provider settings via `providerSettings` and
  `dekopon:settings/config@0.1.0`; agents cannot supply the OpenObserve endpoint,
  organization or stream through this interface.
- Broker-only additional CA bundles for provider HTTPS (alongside public roots), separately
  configured from exact-authority non-public HTTPS egress with private-unicast DNS checks.
- `kind: openrouter` models in `dekopond`: OpenRouter streaming inference with strict authored
  generation, reasoning, routing and optional explicit system-prefix cache controls, native
  reasoning replay and `session_id` sticky routing.
- Reusable async model clients, per-session blocking bridges, `with_loopback_endpoint` test
  overrides and a `compare_models` embedding example.
- Model exchange timing, identity, requested controls, cache-write usage and bounded failure context
  in telemetry, without credentials, affinity identifiers or private reasoning.

### Changed

- Move Codex and OpenAI-compatible generation onto pooled cancellable async HTTP; silent reads
  observe Stop, and each model call has one total deadline across preparation, send and read.
- Replace Rust `ModelError` with typed `InferenceError`; `Interrupted` becomes `Cancelled`.
- Treat chat-completions `content_filter` finishes as provider failures rather than successful text.

### Fixed

- Mark each gateway agent session with canonical OpenTelemetry GenAI agent name and invocation
  attributes so OpenObserve discovers the configured agent without custom attribute mapping.

## [0.19.0] - 2026-09-21

### Fixed

- Retain freshly authorized late photo references on persistent WhatsApp routes without restarting
  a busy model/provider or starting a delayed paid run. Completion notices ask whether another
  version is wanted and remain available as context for a reply such as “yes” only after successful
  delivery, including acknowledgments delivered while the next request awaits authorization.
  Stop cancels outstanding late intake with atomic completion arbitration and suppresses saturated
  refusals after stopping; new admission fences old assets without deleting retained references.
- Represent unknown chat-asset lengths honestly in model reference notes and provider listings,
  preserving known zero lengths without downloading files for metadata. Upgrade both daemons
  together for nullable asset inventory byte counts; provider WIT is unchanged.
- Collect WhatsApp media bursts until a quiet interval expires, bounded by a configurable maximum
  from the first receipt. `debounceMs` now defaults to 5000ms and `debounceMaxWaitMs` to 15000ms;
  zero still bypasses collection. Existing limits, isolation, cancellation and busy disposal remain.

## [0.18.0] - 2026-09-20

### Added

- Broker-host asset resources and exact-length streamed HTTP bodies move file bytes through
  read-only descriptors instead of provider JSON. Optional broker `assets.rootPath` and
  `assets.maxInFlightBytes` configure private ephemeral spools with fail-fast disk accounting;
  asset mutation grants remain broker-authorized and failed invocations return no asset effects.

### Fixed

- Asset limits count decoded bytes: eight MiB per asset and forty MiB per invocation, including
  base64-backed files. Disk budgets still charge stored bytes, without changing wire metadata.
- Charge every streamed asset occurrence, including response-handle replays, to the invocation's
  shared decoded writer/upload budget before dispatch. Streamed method, URL, headers and literal
  bytes count against the HTTP request grant; encoded asset bytes retain exact wire accounting.
- Reclaim unpinned retained files when their asset-table rows are evicted, preserving queued
  delivery pins and their disk accounting. Refuse retired `attachments[].base64` result envelopes
  without rejecting ordinary attachment metadata.
- Check the first Slack file download URL on the same rule as the redirect hop after it, at the one
  place the bot token is attached. A download URL arrives on the authenticated Socket Mode
  connection, so only Slack itself could name a foreign host; it is now parsed rather than
  prefix-matched and must be an allowlisted Slack host over HTTPS on the default port with no
  credentials in the authority, and a refused URL fails the fetch before any request leaves the
  process.

### Changed

- Reuse test-owned compiled Wasm providers across the broker memory authority-rotation
  test's sequential setups, preserving independent authority state and cold-path tests.

- **Breaking (config):** refuse removed route `providerAttachments` and `chatAssetInputs` keys;
  references resolve automatically, while delivery requires broker-authorized `asset.send`.
- **Breaking (provider SDK):** asset-producing providers must return typed descriptor outputs through
  `dekopon:asset`; retired result attachment objects and data-URL proposals are refused, with no shim.
- **Breaking (behavior):** attach retains but never sends; four new sends per turn, persistent sent
  flags, positional read-only file handles, and five/40 MiB invocation bounds replace expansion.
  Output labels are authoritative with metadata-only mismatch logging; Telegram/WhatsApp deliver
  PNG/JPEG, while file adapters accept concrete valid media types. Failed deliveries are not retried.

- Cut the `input` attribute on `broker.authorize` and `provider.invoke` at 4096 bytes with the
  `…[truncated]` marker and an `input.bytes` sibling carrying the uncut length, the same bound the
  six command fields already take. Operators reading a proposal out of a trace now see its first
  4096 bytes rather than all of it. Recording it unbounded cost one copy of the input JSON per
  installed layer: 96.0 MiB of allocator peak for one 8 MiB image with the console and OTLP layers
  a `dekopon-brokerd` installs, nine times the JSON itself. Input is still recorded
  unconditionally; the attribute is bounded, never the span.

- Deny `clippy::unwrap_used` and `clippy::clone_on_ref_ptr` workspace-wide. Non-test code already
  satisfied both, at one line's cost. Test code is exempt from `unwrap_used` through a crate-root
  `cfg_attr(test, …)` and a per-file allow under `crates/*/tests/`; `clone_on_ref_ptr` is not
  exempt, so a refcount bump reads as `Arc::clone(&x)` in tests too. `expect_used` and
  `indexing_slicing` are not denied yet.
- Warm Linux amd64/ARM64 release dependency caches on main and restore them across
  subsequent releases without creating new tag-scoped Linux build caches.
- Separate workspace test compilation and execution into CI steps, run doctests once,
  and restore Swatinem Rust dependency artifacts from a dedicated main-branch cache warmer.

### Fixed

- Build model request bodies as borrowed typed values and serialize them compactly into one
  exactly sized buffer, with each attachment's `data:` URL encoded straight into it. A turn
  carrying one 8 MiB image allocated 33,835,888 bytes for its Responses body and 134,502,934 at
  four images, rebuilt on every step of the turn; the 89.5 MB buffer `ureq`'s pretty JSON body grew
  for a 44.7 MB request was the largest single allocation on the image path. The request now
  declares its `Content-Length` and is compact rather than pretty; every field, option and fallback
  is unchanged.

- Allocate broker protocol frames at the size they carry. An 11,185,049-byte frame — one chat
  attachment — was held in 22,370,098 bytes, because a buffer that grows by doubling pays for the
  next power of two when the closing quote does not fit. A frame past the configured maximum is now
  refused before any of it is buffered, and an arriving frame still grows only with the bytes that
  actually arrive.

- Size inbound asset buffers from a `Content-Length` clamped to the transport ceiling and cap their
  growth at it, across Slack, Discord, Telegram and WhatsApp. An 8,388,608-byte file ended in a
  16,777,216-byte buffer. The streaming over-limit cutoff is unchanged: a declared length bounds
  nothing.

- Read reply attachments one upload at a time on Slack, Telegram and WhatsApp instead of reading
  all of them before the first upload, move Discord's bytes into its multipart body rather than
  copying them for a retry, and build the local transport's answer line without intermediate
  copies of the base64 — one 8 MiB image left 42,008,399 bytes resident there. Disk leases still
  leave the async worker, and caption, ordering, size-refusal and retry behavior are unchanged.

## [dekopon-chart-0.10.0] - 2026-09-20

### Changed

- Default application version is now 0.18.0.

### Added

- Provision broker-only disk-backed ephemeral asset storage and the corresponding ownership-init
  volume mount. The gateway never mounts the broker asset directory; descriptor passing remains
  the cross-process boundary.

## [0.17.0] - 2026-09-17

### Fixed

- Recover startup and established chat-transport failures through one bounded exponential-backoff
  extension across Slack, Discord, Telegram, WhatsApp and local. Healthy transports serve during
  recovery; flapping spends a finite budget, and any terminal failure drains the gateway and exits
  nonzero for a supervisor restart without replaying outbound effects.

- Pin `tracing-core` to the exact revision of upstream tracing PR #3614, fixing lost cold-callsite
  events/spans when the sole registered dispatcher is scoped to another thread. Direct and
  transitive tracing consumers in workspace-built archives/images share the patched core;
  test assertions and parallelism are unchanged. Downstream crates.io builds do not inherit
  this workspace-root patch.

- Validate inbound WhatsApp PNG signatures without unaccounted scratch writes. Completed asset
  downloads that exceed retention limits now remain unavailable without silently redownloading;
  known-oversized inputs still refuse before transport IO.

- Collect media-first WhatsApp bursts before admission (`debounceMs: 3000` by default, `0` for
  immediate behavior) and Telegram native media groups in a separate fixed 3-second window.
  Bounded, actor-isolated inputs share one lead reply and causally linked execution; fixed-window
  expiry attempts admission immediately, never queues behind active sessions. Oversized native
  Slack/Discord arrays are explicitly refused instead of silently truncated. Multi-message
  WhatsApp webhooks retain distinct receipt identities; pending stops acknowledge even while an
  earlier answer completes. Immediate inputs retain their existing text truncation behavior.

- Outbound image hydration and owned scratch disposal now run off async workers with the delivery
  trace context. Local image answers use the existing separate-reply fallback rather than
  finalizing a progress/stream line in place; text-only finalization is unchanged.

### Changed

- Chat assets now use one gateway-owned disk LRU, configured by `sessions.assetRetentionBytes`
  (256 MiB default; zero disables asset retention/delivery). Model history holds weak references;
  reclaimed images become explicit release notices, and unavailable provider inputs refuse the
  entire edit without refetch or original-image fallback. Validated generated PNGs receive reusable
  scoped `chat-asset` IDs for successive edits and share their stored bytes with outbound delivery.
  Temporary request pins count toward the same budget; storage failure preserves already-executed
  provider outcomes and never retries the paid call.
- Managed broker providers now use SHA-256-addressed, mmap-backed compiled artifacts by default,
  verifying selected compiled hashes once per startup. `compileOnLoad: true` bypasses the cache;
  `compileCachePath` and Wasmtime's compressed cache are removed. Missing indexes compile once;
  other errors fail startup without retry, repair, or fallback. Startup loads one component at a
  time to bound compiler memory. See [migration](docs/upgrading.md#mapped-compiled-providers-0170).

### Added

- Broker provider invocations emit a payload-free linear-memory sizing summary with the largest
  observed individual memory, per-memory cap, completeness, denied/failed growth and outcome,
  alongside actual initial, remaining and consumed Wasmtime fuel when observable. Observations
  include instantiation and survive normal errors and timeouts; cancellation reports omit fuel
  consumption when no final reading exists. Memory is not live heap/RSS or aggregate RAM.
  Enforcement, fuel budgets and reservations are unchanged.
- Startup tracing distinguishes cwasm miss/hit/reuse/bypass, source/compiled sizes and hashes,
  source verification, per-stage compile/hash/publish/verify/deserialize microseconds, and total
  registry load time with outcomes and propagated blocking-task ancestry. Compiled-cache growth
  has fixed object/byte limits and no automatic eviction.

## [dekopon-chart-0.9.0] - 2026-09-17

### Changed

- Default application version is now 0.17.0.
- Gateway scratch is disk-backed `emptyDir` with separate `volumeSizes.gatewayTmp` (320Mi
  default). Existing `volumeSizes.tmp` overrides now affect only broker scratch, still tmpfs.
  Operators must verify deployed scratch mounts separately; no rollout is implied. See
  [migration](docs/upgrading.md#disk-backed-chat-assets-0170).

## [0.16.0] - 2026-09-15

### Added

- WhatsApp PNG/JPEG photo/caption inputs now use the scoped lazy chat-asset flow for broker-authorized
  image editing, and provider PNG output uses bounded Graph media upload and image-ID replies.
  Existing `chatAssetInputs` and `providerAttachments` opt-ins apply; the gateway never holds an
  image-provider credential. WhatsApp enforces a 5,000,000-byte image ceiling, pinned media hosts,
  caption bounds, and partial-message acceptance without automatic retries.

### Changed

- Enabled gateway liveness now defaults to `progress: auto`, preferring native status or
  typing/reaction over redundant progress messages. Explicit `message` remains supported;
  progress/detail Off no longer suppresses requested answer streaming. Auto preserves explicit
  message-backed Stop controls, and configurations that would hide them are refused. Slack's
  definitive native-status refusal tries its configured fallback in the same session; WhatsApp
  remains typing-only. Absent/master-Off liveness stays disabled
  ([migration](docs/upgrading.md#native-first-progress-0160)).

### Fixed

- Update the locked `rustls` dependency to 0.23.45 (and its required `rustls-webpki` dependency to
  0.103.15), fixing TLS 1.3 handshake messages accepted across encryption-level boundaries
  ([RUSTSEC-2026-0285](https://rustsec.org/advisories/RUSTSEC-2026-0285)).

## [0.15.2] - 2026-09-14

### Added

- A route may set `limits.scriptTimeoutMs`, the wall-clock deadline one `dekopon-shell` script runs
  under, in the same block as `maxSteps`, `maxCapabilityCalls`, and `maxDurationMs`. It was
  `dekopon-shell`'s own 30-second default and no configuration reached it, so every script on every
  route ended at 30 seconds whatever the route's `maxDurationMs` said: a `gpt-image.edit` call the
  image route had accepted was killed at exactly 30000ms and the broker call in flight was abandoned
  with the script. Omitting the field keeps that 30000ms default. Startup refuses `0`, and refuses a
  `scriptTimeoutMs` greater than the same route's `maxDurationMs` naming both values, because the
  session bound is reached first and that script deadline could never take effect
  ([`docs/upgrading.md`](docs/upgrading.md#a-route-may-set-the-script-deadline-0152)).

## [dekopon-chart-0.8.2] - 2026-09-14

### Changed

- `appVersion` names `0.15.2`, the application release this chart deploys, so
  `app.kubernetes.io/version` and a default `image.tag` stop reporting `0.15.1` on pods running a
  later one. Nothing else moved: no template, default, or rendered field changed between chart
  0.8.1 and this one.

## [0.15.1] - 2026-09-14

### Fixed

- A provider's own failure reaches the audit record and the model instead of being dropped at the
  broker boundary. A typed `ComponentResponse::Failed` still classifies to `provider-failure`, and
  the provider's `code` and `message` now travel beside that classification: as `detail` on the
  failed `InvocationResult`, as `error.code` and `error.message` on the `broker.execution` audit
  record and the `broker.execute` span, and as the tail of the shell's failure line, which becomes
  `gpt-image.edit: failed: provider-failure: upstream-rejected: the image route refused the request
  with HTTP 400 (moderation_blocked)`. Previously only the classification survived, so an upstream
  refusal existed nowhere in the trace and the model had nothing to relay. Both values are
  provider-authored and bounded — `dekopon_core::ProviderFailureDetail` cuts the code at 128 bytes
  and the message at 1024 on construction and again on decode. **Upgrade both daemons together:**
  the result is strict-decoded, so a 0.15.0 `dekopond` cannot read a 0.15.1 broker's failed result
  ([`docs/upgrading.md`](docs/upgrading.md#a-failed-invocation-carries-the-providers-own-code-and-message-0151)).

## [dekopon-chart-0.8.1] - 2026-09-14

### Changed

- `appVersion` names `0.15.1`, the application release this chart deploys, so
  `app.kubernetes.io/version` and a default `image.tag` stop reporting `0.15.0` on pods running a
  later one. Nothing else moved: no template, default, or rendered field changed between chart
  0.8.0 and this one.

## [0.15.0] - 2026-09-13

### Added

- `dekopon-brokerd` opens `broker.command_run` for every `runCommand`, beneath the client's
  `traceParent`, carrying `word` and `outcome` (`proposed`, `rendered`, `failed`, `error`).
  `provider.run_command` nests inside it, and a failed run's `command.resolve.failed` event lands
  inside it.
- A command's arguments, piped value, and output ride its trace. `shell.command` records
  `shell.command.arguments` (the argv after the word, as a JSON array), `shell.command.stdin` (only
  when a value was piped), and `shell.command.output` (its stdout); `provider.run_command` records
  `command.arguments`, `command.stdin`, and `command.output` (the guest's JSON answer). Each value
  is cut at 4096 bytes on a character boundary and suffixed `…[truncated]`, and a sibling `.bytes`
  attribute carries its uncut length. `dekopon_core::bounded_attribute` and `MAX_ATTRIBUTE_BYTES`
  are the one bound both processes cut through. A public DRN on argv is a name and is recorded; the
  secret it names never enters argv, a guest, or a span.
- A provider command may propose secret use. `CommandInvocation::secret_use` names a
  `SecretUseProposal`, and `CommandRunOutcome::Proposed` carries it on the wire as `secretUse`,
  omitted when `None`, so a proposal without one keeps its shape. The broker leg and the shell pass
  it to the broker, which authorizes it as any other DRN use: capability Cedar, a separate
  `secret.use` decision, and the owner's binding. With the `curl` builtin gone, this is how DRN
  secret use stays reachable; a DRN still never appears in provider invoke input or WIT.
  `SecretUseProposal` and `SecretDrn` are re-exported from `dekopon-provider-sdk`. See
  [`docs/secrets.md`](docs/secrets.md#agent-syntax).

### Changed

- **Breaking.** A provider whose manifest declares capabilities and no command word refuses broker
  startup. `ProviderConflicts` gains `wordless`, and the one startup report names every such
  provider beside any duplicate provider identity, duplicate capability, or command-word conflict
  in the same set. A component built on `dekopon:provider@0.1.0` or `0.2.0`, or on the `provider`
  world alone, has no `run-command` export and cannot declare a word, so it no longer loads; this
  reverses 0.14.0's note that a component exporting only `describe` and `invoke` keeps loading.
  [`docs/upgrading.md`](docs/upgrading.md#providers-run-on-argv-only-0150) names the
  fleet releases that declare a word.
- **Breaking (`dekopon-provider-sdk`).** `Provider::run_command` has no default: every provider
  implements it and exports through `export_provider_with_cli!`.
- **Breaking (broker protocol).** `runCommand` requires a W3C `traceParent`, validated exactly as on
  `invoke`, and a frame without one fails to decode. `RequestEnvelope::run_command` and
  `BrokerClient::run_command` take a trailing `trace_parent: TraceParent`. The protocol stays
  `dekopon.dev/broker/v1alpha2` and both envelopes are strict, so 0.14.0 and 0.15.0 daemons refuse
  each other's `runCommand` in both directions: upgrade `dekopond` and `dekopon-brokerd` together.
  `BrokerLeg` sends the calling script span's trace parent, so `broker.command_run` joins the
  session trace.
- **Breaking (API).** `CommandInvocation`, `CommandRunOutcome::Proposed`, and `dekopon-shell`'s
  `CommandRun::Proposed` gain `secret_use`, so a struct literal or exhaustive pattern has to name
  it, and `CapabilityInvoker::invoke` takes it as a third argument.
- **Breaking (audit records).** Storage-backed invocations are no longer traced blind.
  `broker.invocation`, `broker.authorize`, `broker.execute`, and `provider.invoke` record the
  capability, provider, subject, agent, `via`, and `input` they record for any other capability,
  with `storage`, `storage.namespace`, and `storage.reset` on top, and `recordDeliveredTurn` opens
  a complete `broker.invocation`. Storage-backed `broker.decision` and `broker.execution` records
  carry `principal`, `actor`, `via`, `subject`, `provider`, `authorizedBy`, `policyRevision`,
  `policyIds`, `policyDigest`, `secret`, and `credential` like any other, beside
  `storageScopeCommitment` and the storage evidence. That evidence reports exact `readBytes` and
  `writeBytes` where it reported powers-of-two `readByteBucket` and `writeByteBucket`.
- **Breaking (telemetry).** `shell.command.kind` loses `capability` and `not-granted`: a provider
  word is `provider-command`, and a capability-shaped word is `not-found`.
  `shell.script.capability_commands` counts provider command words.
- `dekopon-agent` reports one `ToolStarted`/`ToolFinished` pair per tool use instead of two, under
  the command word. A command that proposes a capability finishes with that call's outcome, or
  `failed` when the call never happens (not granted, budget spent, deadline); one that proposes
  nothing finishes with its own outcome. `ShellRuntime` settles a pending report through the new
  defaulted `CapabilityInvoker::script_finished` before a script's result returns to the loop.
- `dekopon-agent`'s `bash` tool description says provider command words are programs (run
  `<word> --help`), that `cap --list` shows the granted capability IDs, and that a DRN goes only to
  a provider command whose `--help` accepts one. It no longer teaches capability identifiers as
  commands, `--kebab-case` flag-to-JSON input, `cap <id>` invocation, `cap --describe` schemas, or
  the `curl` builtin.
- The `http-probe` test fixture answers the `httpprobe` command word: `httpprobe fetch`,
  `httpprobe conditional-write`, and `httpprobe purge`, one subcommand per capability and one
  kebab-case flag per input field, each building the input object the capability read before.
  `httpprobe fetch --bearer <DRN>` and `--basic <USER> <DRN>` propose secret use, which the broker
  tests drive end to end. Its component exports `run-command`, which the WIT package workflow now
  expects.
- `ci/fetch-external-provider-components.sh` pins JSONPlaceholder to `v0.3.0`, which answers the
  `placeholder` command word.

### Removed

- **Breaking (`dekopon-shell`).** Agent-facing JSON invocation. Argv through a provider command word
  is the only way a script reaches a provider; see
  [`docs/upgrading.md`](docs/upgrading.md#providers-run-on-argv-only-0150).

  - The shell no longer rewrites `--kebab-case` flags into a camelCase JSON object. A provider
    parses its own argv, so a snake_case provider no longer receives keys it refuses.
  - A capability identifier is not a command word. `wikipedia_page --title X` or
    `cli-probe.upper --text x` is an ordinary unknown command: exit 127, `command not found`,
    whether or not the session holds the capability.
  - `cap <id> …`, with flags or a raw `{json}` object, no longer invokes; every form but two is a
    usage error at exit 2. `cap --list` (`-l`) prints the granted capability identifiers, and
    `cap --describe <id>` (`-d`) prints the identifier and its description without `inputSchema`.
    A word's `--help` documents its arguments.
  - `CapabilityInvoker::grants_namespace` (and its `SessionInvoker` and `BrokerLeg` impls),
    `CapabilityDescription::input_schema`, and `dekopon_shell::value::object_from_pairs` are gone
    with the paths they served.

  Capability identifiers, Cedar policy, constraint sets, and constraint-set `credential:` injection
  are unchanged: `probe upper --text hello` authorizes as `cli-probe.upper`.
- **Breaking (`dekopon-shell`).** The `curl` builtin and all of its `curl_capability` plumbing,
  including `Interpreter::with_curl_capability` and `dekopon-agent`'s
  `ShellRuntime::curl_capability`. `curl` leaves `dekopon_core::RESERVED_COMMAND_WORDS`, so a
  provider may claim it; until one does, `curl https://…` exits 127, `command not found`.
- **Breaking (`dekopon-core`).** `CommandWordConflictKind::CapabilityShaped`. A command word
  containing `.`, `-`, or `_` shadows nothing now that capability identifiers are not commands, so
  it follows the ordinary reserved, duplicate, and repeat rules.
- **Breaking (`dekopon-provider-sdk`).** `export_provider!` and `export_provider_with_bindings!`,
  with the SDK's own import-free bindings and its `wit-bindgen` dependency.
  `export_provider_with_cli!` is the export; a provider with host imports adds them to a world that
  includes `dekopon:provider/provider-cli@0.3.0`.
- **Breaking.** The echo example provider, from the container image, CI, the chart's default, and
  `ci/fetch-external-provider-components.sh`, which no longer accepts `echo`. The in-tree
  `cli-probe` fixture replaces it as the no-network default: word `probe`, capabilities
  `cli-probe.upper`, `cli-probe.count`, and `cli-probe.reverse`, input `{"text": "…"}`. The image
  ships `cli-probe-provider.wasm` beside `http-probe`, JSONPlaceholder, and gh, so a `broker.yaml`
  naming `/opt/dekopon/providers/echo-provider.wasm` refuses to start: point it at
  `cli-probe-provider.wasm` and move `echo.echo` constraint sets and Cedar actions to
  `cli-probe.upper` on provider `cli-probe`. The OpenObserve smoke test (`examples/otel-traces/`)
  drives `probe upper --text` against the tracked component, so the OTLP and CLI smoke CI lanes
  fetch no standalone provider.
- The `provider-v0-1-compat` fixture, source and component, with the WIT package workflow's
  inspection of it. A two-export `dekopon:provider@0.1.0` component cannot declare a command word,
  so nothing loads one.

## [dekopon-chart-0.8.0] - 2026-09-13

### Added

- `deploymentAnnotations` renders on the Deployment object's own `metadata:`, which is where a
  Secret-watching restarter such as Stakater Reloader reads its configuration. `podAnnotations`
  goes on the pod template, where such a controller never looks, so the two are separate values.
  The default is empty and a release that sets neither renders exactly as it did.

### Changed

- The default `broker.config.inline` loads `/opt/dekopon/providers/cli-probe-provider.wasm` and
  authorizes exactly `cli-probe.upper` for the pod's own UID (policy `@id("pod-probe")`), replacing
  the echo example. It starts only on an image that ships `cli-probe`, and a values file that still
  names `echo-provider.wasm` or `echo.echo` fails broker startup.

## [0.14.0] - 2026-09-13

### Added

- One vocabulary for everything a waiting person is shown while a session runs, mapped down to each
  transport's own surfaces. `ChatDriver` replaces `ChatReplier` and `ChatActivity`, and exposes
  typing, native status, an editable progress message, a streamed answer, an inbound reaction, and a
  cancel button as capability objects a transport either implements or does not. One per-session
  policy task owns timing, budgets, and the single message the gateway may edit: a reaction and a
  typing lease at t=0, a progress message posted on the first text delta, capability call, or
  15-second keep-alive tick and never on a fast one-turn answer, keep-alives at 15 s, 45 s and then
  every 60 s up to ten, edits coalesced inside each transport's minimum interval and bounded at 60
  per session, and the answer finalized into that same message at the end.
- `liveness:` per transport, with `progress`, `stream`, `cancelButton`, `keepAlive`, and five
  operator `templates`; `progressDetail` per route (`off`, `plain`, `detailed`); top-level
  `stopWords:` (default `[stop, cancel]`); and `limits.maxDurationMs` per route. Every setting a
  transport cannot honor is a startup refusal naming it, reported together with every other problem
  in the file.
- Stopping a run on every transport, not only the ones with a native Stop. A stop word in the
  conversation, a cancel button on the progress message where the service has components, an
  operator shutdown, and the new wall-clock budget all reach one cooperative decision; only the
  subject who started a session may stop it, and another person's press is acknowledged and ignored.
  Partial streamed text stays on screen with the stopped line after it, and a stop that arrives once
  the loop already has an answer is refused as `already-ended` rather than landing underneath it.
- `gateway.progress` on the message's own trace, one record per event, carrying counters, durations,
  and the provider's own command word and never a prompt, an argument, a provider result, or model
  text. `gateway_progress_rendered`, `gateway_progress_degraded`, `gateway_progress_budget_exhausted`
  and `gateway_progress_dropped` are its debug-level rendering counterparts.
- `dekopon-agent` reports what a session is doing: `progress::ProgressEvent` and `ProgressSink`,
  installed with `prompt::SessionInputs::with_progress` and `BrokerLeg::with_progress`. The loop
  reports each model turn, each streamed fragment, each answer, and how the session ended; the
  broker leg reports each command word, capability call, and accepted attachment. An absent sink
  is a no-op at every seam.
- `docs/chat-progress.md`: the design of record for chat progress, liveness, streaming, and
  cancellation — the vocabulary, the driver trait, the policy's rendering and terminal rules, and
  the limits that are accepted rather than solved.
- The development transport is the reference chat driver: typing, native status, an editable
  progress message, a streamed answer, a reaction, and a cancel acknowledgement each arrive as one
  JSON line, and an inbound `{"stop": true}` line cancels the run on that conversation.
- Discord shows what a session is doing: a typing lease renewed inside its ten-second window, a
  tangerine reaction on the question, an editable progress message carrying a danger-styled Stop
  button, the answer streamed by cumulative edits, and the answer finalized in place when it fits
  one message.
- Pressing Stop on Discord is acknowledged in the transport reader with a type 7 `UPDATE_MESSAGE`
  that rewrites the message and removes the button, before the press reaches the routing loop.
- A streamed answer the policy had to cut ends with `…` on Discord and on the development
  transport, so the text on screen says it is not the whole answer yet.
- Slack sessions now show what they are doing: a progress message posted as a thread reply, edited
  in place, and finalized as the answer; the model's answer streamed through
  `chat.startStream`/`appendStream`/`stopStream`, carrying a `…` once the answer is cut to fit the
  stream while the closing message still holds it whole; and a Block Kit Stop button on classic
  apps whose press arrives as `block_actions` over Socket Mode.
- Telegram sessions show an editable progress message, stream the answer into it by cumulative
  `editMessageText`, react to the message being answered, and carry an inline Stop button whose
  press is acknowledged inside the long-poll reader before the cancel request reaches the gateway.
  A stream is cut at 4,000 Unicode scalars rather than at the Bot API's 4,096 UTF-16 units, which
  leaves room for the ellipsis a cut render ends in: an edited message that simply stops looks
  finished.
- WhatsApp sessions show Meta's typing indicator, fused with the read receipt on the message being
  answered and re-posted every 20 seconds while the session runs; whether re-posting renews Meta's
  25-second dismissal is unverified against the Graph API.
- Shared chat-progress test scaffolding in `dekopon-test-support`: a script runtime that parks
  inside `run_script`, a streaming model that hands out one recorded event per release and can hold
  a silent phase open to a caller-chosen deadline, a chat driver whose capability objects are
  switched on per test with per-object failure injection, recorded OpenAI chat-completions and
  Codex Responses SSE transcripts, and a capture layer that records each event's whole enclosing
  span scope rather than only its immediate parent.
- Streaming model turns. `ChatModel::complete` takes an event callback and reports a turn's
  visible answer text as it arrives; returning `ControlFlow::Break` drops the response body,
  closes the connection, and answers `ModelError::Interrupted`. New `dekopon_model::ModelText` and
  `dekopon_model::TurnEvent`; `ModelText` can be filled from bytes only inside `dekopon-model`, so
  nothing else can put reasoning, tool-call arguments, or tool output on a chat surface.
- `stream` on `kind: openaiCompatible` models, default `true`. Streaming requests send `stream:
  true` and `stream_options.include_usage`; `stream: false` omits both fields and reports no
  events, for an endpoint or proxy that gets event streams wrong. `kind: chatgptSubscription`
  always streams and has no such field.
- `inspectAgentConfig: false` on a route withholds `inspect_agent_config` from that route's
  sessions: the tool is absent from the model's list and a scripted call to it is an unknown tool.
  Default `true` keeps today's behavior. It removes the structured dump — description, model class,
  limits, and the agent's standing orders verbatim — and nothing else; the instructions are still
  the system prompt, so secrecy from a determined user is the model's obedience rather than a gate.
- A Cedar `context.conversation` record — `kind`, optional `container`, `id`, optional `thread` —
  replaces the `context.channel` and `context.conversation` strings on every action. `container`
  and `thread` are optional in the schema, so a policy reading either without a
  `context.conversation has …` guard fails strict validation when the broker loads it. A stale
  `context has channel && context.channel == …` does *not* fail: Cedar types the guard as false and
  short-circuits, so the statement loads and silently stops matching — grep for it.
- Per-conversation-kind liveness overrides: `liveness.conversations.<kind>` overlays `progress`,
  `stream`, `cancelButton`, and `keepAlive` (which replaces the base block whole) on the transport's
  own settings. `mode`, `classicFallback`, and `templates` are transport facts rather than budget
  knobs and are not overridable, and `progressDetail` stays the route's axis. A key naming a kind
  the transport never produces, or an override a transport cannot honor, is a startup refusal with
  the base block's own wording.
- Durable-memory namespaces now derive from the conversation: `channel := conversation.id` and
  `conversation := conversation.key()`. Slack and non-thread Discord namespaces are byte-identical
  to 0.13; WhatsApp, Telegram topics, and Discord threads rotate and start empty, with no migration
  ([`docs/upgrading.md`](docs/upgrading.md) names the three).
- `http.plaintextHosts` in `broker.yaml` opts exact hostnames out of the native HTTP host's
  loopback-only plaintext rule. Plaintext `http://` is still refused to everything else, because a
  credential injected into a request that crosses a network in the clear is a credential on that
  network; a broker owner who runs a service that speaks only plaintext on a network they control
  — an OpenObserve ingest at `rpi.lan`, an in-cluster service address — now names it rather than
  choosing between no telemetry and no rule.

  Entries are exact hostnames matched case-insensitively: no wildcards, no ports, no schemes, no
  paths. One that is none of those refuses startup naming the entry, and a non-empty list is logged
  once at INFO as `http plaintext hosts allowed: [...]`. The field is broker-level rather than
  per constraint set because "this hostname may be spoken to in the clear" is a fact about the
  network the broker runs on, not about one capability.

  The list widens nothing by itself: a request still needs the constraint set to name its
  destination in `allowedHosts` and still needs that set's `allowPlaintextLoopback`. Default empty,
  which is the previous behavior exactly.

### Changed

- **Breaking (configuration).** Routes match a `conversation` — a kind list or the word `any`, an
  optional `container`, and optional `ids` — and `chatScopes` grants in `broker.yaml` use the same
  selector. `match:` and `breadth:` are gone, and a file still carrying either refuses to start
  naming `conversation:`. Threads under a routed channel now answer: a route or a grant naming a
  parent claims the threads under it when its kind list includes `thread`, where before a Discord
  thread was a separate channel id that matched nothing. Slack multi-person DMs, which used to
  arrive as `channel`, are `groupDirectMessage`, so a Slack route that should keep answering them
  writes `kind: any` or lists the kind. `exactConversation` has no replacement: a grant names a
  parent conversation, never one thread. [`docs/upgrading.md`](docs/upgrading.md) has the migration.
- **Breaking (configuration).** The route's memory window, which was also spelled `conversation:`,
  is `memory:` with the same fields. A `mode:`, `scope:`, `idleTimeoutMs:`, `maxTurns:`, or
  `maxBytes:` key under `conversation:` is a startup refusal naming the rename rather than an
  unknown-field message about the match block it landed in.
- **Breaking (configuration).** `activity:` is replaced by `liveness:`. No transport has an
  `activity` field any more, so a configuration that still carries one no longer decodes, and the
  refusal names `liveness:` and where `classicFallback` goes instead of listing the keys a transport
  does accept. `mode` and `classicFallback` keep their meanings and values, so a rename alone
  reproduces the previous behavior: [`docs/upgrading.md`](docs/upgrading.md) has the migration.
- **Breaking (API).** `ChatTransport::driver()` replaces `replier()` and `activity()`;
  `TransportEvent::CancelRequested` replaces `SessionStopped`; and `InboundMessage.liveness` replaces
  `.activity`. Every session now registers for cancellation, where previously only a transport with a
  native Stop control did.
- The session's policy task is the only writer of a terminal message once a session has started, so
  `Stopped.` can no longer land ahead of the partial answer it follows.
- The prompt loop streams every model turn through `ChatModel::complete`'s per-event callback: it
  forwards visible text as it arrives, bounded at 8 KiB of cumulative text per turn, and stops the
  turn between events when the cancellation probe fires. `prompt.model_turn` gains `stream.deltas`
  and `stream.first_delta_ms`; an interrupted turn records `agent.model.answer` with the partial
  text and `stream.interrupted = true`, and `accounting.model.turn` with `outcome = interrupted`
  and no usage.
- `prompt::CancellationProbe` gains a defaulted `cancel_source`, so an embedder that knows whether
  a person, a shutdown, or a budget asked for the stop can say so; the default reports the
  embedder itself.
- `attachment::strip_attachments` answers with the accepted attachment sizes alongside the
  refusals, and `attachment::ATTACHMENT_MEDIA_TYPE` is public: a progress surface names the file
  that arrived before the reply carrying it is posted.
- Slack's Agent session status and `:tangerine:` reaction moved behind the new driver capability
  objects, and the reaction stays strictly the fallback: it is offered to a classic app, or to an
  Agent installation only after Slack has permanently refused it a native status, never beside a
  working spinner. Every transient Slack call — status, reaction, progress, stream — shares one
  429 cooldown and is never retried, because Tier 3 is counted per app per workspace across
  sessions.
- Telegram's typing action, reactions, progress edits, and button acknowledgments share one
  two-second deadline and one server-directed cooldown, and a cooldown is now reported as a
  failure with its cause rather than as a silent success.
- Both model backends read server-sent events through one parser bounded at 16 MiB, and the
  chat-completions accumulator tolerates what compatible endpoints actually send: `delta.content`
  null, `usage` null, a whole tool call in one fragment, and every call of a batch reported at
  index 0. A streamed turn equals the non-streaming parse of the same completion; a stream cut off
  before `[DONE]` or a finish reason fails naming that rather than passing a half answer off as
  the whole one.
- The gateway's end-to-end test model now answers as a server-sent event stream rather than one
  JSON document, because that is the path the model client takes by default.
- `ci/fetch-external-provider-components.sh` pins a release tag, checksum, and size per provider
  rather than `v0.1.0` for all three. Echo, JSONPlaceholder, and memory-chat all move to `v0.2.0`,
  their first builds on `dekopon-provider-sdk` 0.13.0 — the `v0.1.0` assets emit `idempotency`, so
  they no longer load.
- `gateway_progress_degraded` carries the `category` of the failure that stopped the rung.

### Removed

- **Breaking.** `crates/dekopond/src/activity.rs` and every name it owned: `ChatActivity`,
  `ChatReplier`, `ActivityTarget`, `ActivityMode`, `NativeActivityConfig`, `SlackActivityConfig`,
  `SlackActivityFallback`, `ActivityLease`, `ActivityControl`, `SessionStop`, `StopReply`,
  `TransportEvent::SessionStopped`, `ChatTransport::replier`, `ChatTransport::activity`, and
  `InboundMessage.activity`. Nothing is aliased, deprecated, or kept behind a flag.
- **Breaking.** `ChatModel::complete_with` and the two-argument `ChatModel::complete`.
  Implementations now define one `complete` taking `options` and an event callback; one that cannot
  stream calls the callback zero times and returns the whole turn.
- The producer-less `FailureClass::WallClock` and `FailureClass::Provider` variants, and
  `BudgetLimit::Steps` and `BudgetLimit::CapabilityCalls` with their `budget:steps` and
  `budget:capability-calls` cancellation labels. A route's `maxDurationMs` is the only budget that
  cancels a session; step exhaustion is `Failed { class: StepBudget }`, and the capability-call
  ceiling is a shell budget error the model reads and recovers from.
- **Breaking.** Deleted every pre-0.13 provider compatibility path. A provider component must now
  be built on `dekopon-provider-sdk` 0.13.0 or later, and the whole fleet must be rebuilt and
  re-pinned before the broker is upgraded; see
  [`docs/upgrading.md`](docs/upgrading.md#rebuild-every-provider-component-on-the-0130-sdk-0140).

  - A manifest carrying the retired `idempotency` field is refused at `describe`. 0.13.0 read and
    dropped the field for one release; `deny_unknown_fields` is back on `ProviderCapability`, so
    the refusal now names it as it names any other unknown field.
  - A component exporting only `resolve-command` no longer loads. The host looks up `run-command`
    alone, and a manifest declaring `commandWords` behind a component with no callable
    `run-command` is refused at load. A component exporting only `describe` and `invoke` — the
    unchanged base `dekopon:provider` world — keeps loading.
  - `Provider::resolve_command`, `CommandResolution`, `export_provider_with_commands!`, and
    `host::RESOLVE_COMMAND_EXPORT` are gone from `dekopon-provider-sdk`. `Provider::run_command`'s
    default no longer delegates to the rewrite; it refuses, which is what a provider declaring no
    command words wants. `host::CommandExport` collapsed to `Present`/`Absent`/`Mismatched`, which
    no longer carries an export name, and `host::parse_command_run` is gone — decode the guest's
    answer as `CommandRunOutcome` directly. `BrokerHostError::CommandExportSignature` lost its
    `name` field for the same reason.
  - The `resolveCommand` broker operation is removed from the wire: `BrokerRequest::ResolveCommand`
    and `BrokerResponse::CommandResolution` no longer exist, and a broker answers that operation
    tag with `invalid-request`. It was kept for one release for a client predating `runCommand`.
  - The `provider-v0-2-compat` fixture, which existed only to prove a `resolve-command` guest still
    ran, is deleted. `storage-probe` moved to the `provider-cli` world and `run_command`.
    `provider-v0-1-compat` stays: the two-export `dekopon:provider@0.1.0` world it pins is
    unchanged, so it tests a current contract rather than a tolerance.

  The published `dekopon:provider@0.3.0` WIT text is unchanged. Published package versions are
  immutable, ten provider repositories have vendored that exact text and gate on its digest, and
  the host resolves a command export by name rather than by world version — so retiring the
  host-side and guest-side machinery is the whole breaking change, with no second round of fleet
  churn behind a package bump.

### Fixed
- A streamed request that an `openaiCompatible` endpoint answers with a whole JSON document (a stub, a buffering proxy) now fails at once naming `stream: false` as the fix, instead of failing at the end of a stream that never was one. `accounting.model.turn` with `outcome = "failed"` and `gateway_session_failed` carry the `error` that produced them.

- The Discord transport records why it dropped an inbound message as `drop.reason` on its
  `transport.receive` span, so a message the gateway never answers says so in its own trace
  instead of vanishing.
- A capability identifier a model invents — `cap <anything>` in a script — no longer reaches the
  progress line. The broker leg reports `ToolStarted` and `ToolFinished` only for a capability the
  session holds, the same check bare-word dispatch already made; an unheld identifier is refused
  exactly as before, and its refusal stays on the trace.
- A progress `post` or first stream render that misses its two-second deadline stops that rung for
  the session instead of posting a second message beside one the gateway cannot name, and a
  `finalize` that misses it is no longer followed by a delete: the answer is posted beside the
  surface rather than replacing a message that may already carry it.
- A session that fails or declines while its answer is streaming closes the stream in place, with
  the partial answer above the failure sentence, instead of leaving the stream open and posting
  that sentence as a second message.
- A Slack or Discord Stop button carries the exact conversation key the session registry holds. A
  press in a real (uppercase) Slack channel, and a press in a Discord thread, previously routed a
  second spelling of that key and stopped nothing.
- A Slack `app_mention` carries no `channel_type`, so the gateway resolves the conversation's kind
  through one bounded, cached `conversations.info` call. A mention in a direct message or a
  multi-person DM was minted as a `channel` before, and matched no `directMessage` or
  `groupDirectMessage` route. Both Slack app manifests gain `channels:read`, `groups:read`,
  `im:read`, and `mpim:read`, and the classic manifest enables interactivity so a Stop press
  reaches the gateway; reinstall the app.
- The Slack message that opens a thread is no longer read as a thread under itself: a `thread_ts`
  equal to the message's own `ts` is the opening post, and it keeps the kind of the conversation it
  was posted in.
- Every line on the development transport is addressed, so a local `channel`, `thread`, or
  `groupDirectMessage` line reaches its route; the owner-only socket is the authentication.
- Telegram treats `message_thread_id` as a forum topic only when `is_topic_message` says so, so an
  ordinary reply in a non-forum supergroup or a private chat no longer becomes a conversation of
  its own. A topic id the Bot API would never mint drops that one update instead of abandoning the
  rest of the acknowledged poll batch.
- A WhatsApp delivery is answered only when one of its own `contacts` is the message's sender, and
  each dropped message records its own reason instead of overwriting the delivery's shared trace.

## [dekopon-chart-0.7.0] - 2026-09-13

### Changed

- `values-pr-summarizer-linter.yaml` is written in 0.14.0's configuration vocabulary: the Slack
  transport's `activity:` block is `liveness:` carrying `progress: message`, the route matches
  `conversation: { kind: [directMessage] }` rather than `match:`, its memory window is `memory:`
  rather than `conversation:`, and the broker's chat-scope grant names
  `conversation: { kind: any }` rather than `breadth: transportWide`. The chart ships that file and
  both daemons refuse to start on the old spelling, so the 0.6.0 archive's copy rendered against a
  0.14.0 image is a pod that never becomes ready. The templates are unchanged — they pass values
  through — so a deployment with its own values file migrates on its own schedule, which
  [`docs/upgrading.md`](docs/upgrading.md) describes.

## [dekopon-chart-0.6.0] - 2026-09-12

### Added

- `broker.providerSet.*` makes a managed provider set reachable by the broker: `enabled`, `subdir`
  (a single segment on the state claim, default `providers`) and `mountPath` (where the broker
  container sees it, default `/var/lib/dekopon/providers`). It is off by default and changes nothing
  in a release that leaves it off. Enabled, the init container creates that subdirectory and hands
  it to 65532 as `0700` — and only it, not recursively, never the claim root's other subtrees and
  never the gateway's credential directory — and the broker container mounts it by `subPath`, a
  sibling of its ChatGPT credential mount rather than a child of it. The gateway receives no mount
  for it and the claim root stays unmounted in both daemons, so the two-UID isolation is unchanged.
  Writing the lock and the blob store there is an operator-owned step outside this chart —
  `dekopon-brokerd provider sync`, on a Raspberry Pi deployment an Argo `Sync` hook Job in an
  earlier wave — and it has to have run before the pod rolls.

  Without this a `broker.yaml` whose `providerSet` names paths under `paths.stateDir` could not
  start on chart 0.5.0: the two-UID split stopped mounting the state claim into the broker at all,
  so the lock was not there to read. Chart 0.2.0 only resolved those paths because the broker
  mounted the whole claim, which 0.5.0 deliberately withdrew.

  The chart refuses to render when `subdir` is not one non-dot path segment, when it collides with
  `broker.chatgpt.subdir` or `gateway.chatgpt.subdir` — the second would hand the gateway's rotating
  credential to the broker's UID — or when `mountPath` is not canonical absolute or would overlap
  another of the broker's own mounts.
- `ci/verify-init-permissions.sh` proves the set: the init container's real command creates and
  claims the subtree, a store written there survives a restart copy, UID 65532 reads a lock through
  the same `subPath` mount the broker container renders while every ancestor satisfies the
  group/world-writable check the broker applies, and the rendered gateway mounts neither that
  directory nor the claim.

## [0.13.0] - 2026-09-12

### Added

- `dekopond` opens a message's trace where the transport received it. `transport.receive` is entered
  before the payload is parsed, so Slack's envelope acknowledgment, WhatsApp's HMAC check and the 200
  that answers it, Telegram's `offset` advance, Discord's addressing decision, the local transport's
  line parse, and the routing decision itself all land inside the trace of the message they concern —
  including `gateway_message_ignored`, which previously had no trace to be read in. `gateway.message`
  nests under it and closes it, so the receive span measures receipt and dispatch rather than the
  session. It carries `transport.kind` and `message.id`, the service's own identifier for the turn,
  and never the sender or the text; a receipt that routes nothing closes without an identifier, which
  is the trace that answers why a message went unanswered. The trace root was `gateway.message`,
  opened after routing had already succeeded, so everything before it was unreconstructible.
- Broker IPC supports distinct mapped peer UIDs through a broker-owned `0660` socket
  in a non-writable shared-group directory. Owner-only `0600` clients remain supported;
  real peer authentication, server-UID pinning and private credential/store checks remain
  enforced. Group membership grants reachability, never identity or authorization.
- Added a `chatgptSubscription` credential kind to the broker's owner-only credentials file. It names
  an absolute `authFile` rather than a `secret`, and the broker resolves it once per authorized
  invocation through the one implementation of that protocol, `dekopon_model::chatgpt::CredentialFile`
  — now public and shared with `dekopon-model`'s `chatgptSubscription` model client — so the refresh
  60 s before expiry, the advisory lock on a sibling `.lock` file, the adoption of a newer record
  another process wrote, and the atomic write-back have exactly one definition. The renewal is the
  broker's own HTTPS call: it is not charged to the invocation's `maxRequests`, produces no
  `HttpCallEvidence` entry, and leaves `credentialInjected: true` and the symbolic credential name in
  audit exactly as `bearerToken` does. Startup proves the `authFile` through
  `read_trusted_file(.., FileTier::Private, ..)`, requires its parent directory to be owner-only and
  writable because a rotation renames a sibling temporary file over the target, parses the document,
  logs how long the access token has left, and refuses to start naming the cause otherwise. A retired
  refresh-token family (`invalid_grant`, `refresh_token_reused`, `refresh_token_invalidated`,
  `refresh_token_expired`) fails that invocation as `credential-unavailable` and logs
  `broker_chatgpt_credential_reauth_required`; transport failures and 5xx answers fail as
  `credential-refresh-failed`; either way every other capability keeps serving. The new
  `broker.credential.refresh` span records `outcome` as `current`, `adopted`, `rotated`,
  `rotated-unsaved`, or `failed`. Give the broker its own `dekopond auth chatgpt login --auth-file`:
  sharing one file with the gateway eventually revokes the token family for both.
- `dekopon-http-host` exposes `destinations_cover`, re-exported by `dekopon-broker-host`, so the
  policy layer's startup coverage check and `BoundCredential::covers` are one comparison. A
  refreshing credential has no rendered value to ask at startup, and a second implementation could
  accept a host the injector then refuses — the runtime mismatch that check exists to make
  unreachable.
- `BoundCredential` can carry one fixed companion header beside `authorization`, and
  `BoundCredential::chatgpt_subscription` uses it for `chatgpt-account-id`, whose value is a claim
  inside the access token a guest never sees. It is one credential rather than a generic header sink:
  the companion is inserted under the same destination-binding decision as the bearer token, a guest
  that sets its name is refused rather than overwritten exactly as for `authorization`, its bytes stay
  outside accounted request size, and `HttpCallEvidence` gained no field for it.
- Added strict route-level `conversation.scope` for persistent gateway history:
  `privateConversation` remains the omitted-field default and keys transcript plus attachment state
  by agent, configured transport, transport-derived conversation, and canonical authenticated
  subject; explicit `sharedConversation` drops only the subject component. Shared user turns carry a
  gateway-authored canonical-participant label into current and replayed model prompts, while
  private and one-shot prompt bytes remain unchanged. Effective scope appears in credential-free
  agent configuration inspection. Generation-fenced commits and attachment access prevent stale
  in-flight work from recreating history, publishing metadata, or fetching bytes after grant
  changes, empty-grant removal, idle replacement, or capacity eviction, while retaining
  same-generation append/inventory reuse and cache-lane behavior. Shared scope still authorizes every
  participant and message independently; it is not global agent/team memory, and its canonical
  participant identifiers reach the model provider independently of what telemetry records.
- Added cooperative cancellation to `dekopon-process`: `CancelSignal::pair` yields a cloneable
  `CancelHandle` whose idempotent `cancel` makes the supervisor abort a
  `ProcessMetadata::cancellable` node at its next await and then still join it, surfacing
  `ProcessOutcome::TaskFailed` with `is_cancelled()`; a node that already returned keeps its real
  result, dropping every handle (or `CancelSignal::never`) never cancels, and the `process.node`
  span records `process.interruptibility` as `cancellable` and a requested cancellation as
  `process.outcome` `cancelled`. The broker leg in `dekopon-agent` is the one cancellable
  consumer: a gateway session's Stop abandons an in-flight command run through it.
  `CancelSignal::is_cancelled` is the same request read synchronously, for a boundary that must
  decide whether to start work rather than await its end; `BrokerLeg::invoke` takes it and answers
  a capability call proposed after the Stop with the same `session-cancelled` refusal, before any
  proposal is built. That check used to be a `dekopond`-internal invoker wrapper around the leg,
  which is deleted: a forwarder in front of the dispatch seam once dropped the `secret.use`
  proposal a gateway session made, and there is no longer anything between the shell and the leg
  to drop one.
- Added `dekopon:provider@0.3.0`, whose new `provider-cli` world exports `run-command`: a command
  word receives its argv and the value piped into it and answers with a capability proposal, text
  it rendered itself (stdout, stderr, and an exit status), or a decline. On the SDK side that is
  `Provider::run_command` (defaulting to the legacy rewrite), `CommandRun`, `CommandRunOutcome`,
  and `export_provider_with_cli!`; `dekopon_provider_sdk::host` carries the plumbing both hosts
  share to read which command export a component offers, gate a manifest declaring `commandWords`
  without one, count argv plus the piped value against the input bound, and decode either
  export's answer into one `CommandRunOutcome`. Both hosts serve the export —
  `ProviderRegistry::run_command` and `command_words_by_provider` on the import-free immediate
  host, `BrokerProviderRegistry::run_command` on the broker host — refuse an oversized input
  before a store exists (`CommandInputTooLarge`), call `run-command` when a component exports
  both, and keep loading components built against `0.1.0` or `0.2.0`, whose legacy export never
  receives a piped value. The `provider` and `provider-commands` worlds are unchanged, every WIT
  mirror moved together, the `cli-probe` and frozen `provider-v0-2-compat` fixtures joined the
  tree, and every repository-owned component was rebuilt with the pinned toolchain.
- Added an optional `clap` feature to `dekopon-provider-sdk`: `cli::run_command` parses a
  command word's argv against a declared `clap::Command` tree and answers as the upstream tool's
  `main` would — `--help`, `--version`, and the `help` subcommand rendered on stdout at status 0,
  an unknown subcommand or a missing argument rendered as clap's usage error on stderr at status
  2, and a well-formed argv handed with the piped value to a dispatch closure whose proposal is
  authorized as any other. The SDK re-exports `clap` so a guest builds its tree (or derives it)
  against the SDK's exact version, compiled without `env` or `color`: no argument can read a
  process environment and no escape sequence reaches the model. Hand-rolled argv handling stays
  the baseline contract; the `cli-probe` fixture now uses the layer and `memory-reservation-probe`
  is the hand-rolled `run-command` guest. `dekopon-provider-sdk-testkit` gained
  `FakeBroker::run_command`, which drives a component's command word through the broker host.
- The broker leg in `dekopon-agent` runs each provider command word as a cancellable
  `broker-command` node: `BrokerLeg::with_cancel_signal` accepts a `CancelSignal`, `dekopond`
  supplies one per session, and a native Stop abandons an in-flight command run instead of waiting
  for the broker's answer.
- `dekopon-shell`'s `CommandRun` gains `Errored` and `Denied` for a run that never reached the
  provider's answer: a broker transport failure, a host refusal or trap, or a task that did not
  complete is reported like a capability that ran and errored (`<word>: failed: <cause>`, exit
  `1`), and a run cancelled underneath its session like a refused capability
  (`<word>: denied: session-cancelled`, exit `126`), so neither reads to the model as a usage
  error it should fix.
- Added the `agent.command.unobserved` audit record, emitted by `dekopon-agent`'s
  `report_unobserved_command_run` when either command leg's process node finishes after its
  caller was dropped: `command.leg` (`broker` or `direct`), a fixed `outcome`, and a fixed
  `error.type`, never the word, the argv, or any text; the cause goes out as an ordinary error
  event beside it. `command_run_from_outcome` maps a wire `CommandRunOutcome` onto the shell's
  `CommandRun` for both legs.
- Added skills, operator-authored reference material an agent reads on demand. `spec.skills` lists
  directories in the Agent Skills `SKILL.md` layout: YAML front matter carrying `name` (equal to
  the directory name; `[a-z0-9-]`, at most 64 bytes) and `description` (at most 1024 bytes), the
  optional `license`, `compatibility`, `metadata`, and `allowed-tools`, and no other key; then a
  Markdown body; every other regular UTF-8 file in the tree is a resource addressed by its
  `/`-separated relative path. `dekopon-config` reads each skill whole at catalog load — paths
  resolved against the catalog file's directory, hidden entries skipped, and a symbolic link, a
  non-regular file, nesting past 4 levels, more than 64 resources, a `SKILL.md` over 64 KiB, a
  resource over 256 KiB, or more than 1 MiB of resources refused — and reports every unloadable
  directory and every repeated name in the one catalog refusal, so a session never touches the
  filesystem. `dekopond` mounts the agent's skills on every session of a bound route. A mounted set
  adds one system message after the instructions listing each skill's name and description only; the
  model reads a body or one resource with `read_skill`, a repeat is answered with a one-line pointer
  at the earlier result, and an unknown name or path is a tool result naming what does exist rather
  than the end of the session. Each read is one `agent.skill.read` record (`skill.name`,
  `skill.resource`, `skill.bytes`, `skill.repeated`) and each refusal one `agent.skill.refused`
  record (`reason` `unknown-skill` or `unknown-resource`), in either payload mode.
  `inspect_agent_config` gains `skills` — names, descriptions, and resource paths, never the text.
  A skill is untrusted model text exactly as `instructions` is: the model reads it in full, so
  nothing secret goes in it, and it grants nothing. `examples/catalog` mounts a
  `pull-request-review` skill on its `reviewer` agent.
- Added `suggest_improvement`, the tool an agent taps the glass with: at most three structured notes
  per session on how its operator could improve it, each a `category` (`instructions`, `skill`,
  `capability`, `tool`, `limits`, `other`), a `target` (at most 128 bytes), a `summary` (512), an
  `evidence` and a `proposal` (2048 each), and a `confidence` (`low`, `medium`, `high`). It is off
  everywhere by default: `routes[].improvementSuggestions: true` offers it on a gateway route, where
  a note reaches telemetry and never the chat. An accepted note is one `agent.improvement.suggested`
  record carrying every field; a note outside an enum, blank, past a bound, or past the session
  limit is answered with the reason and one `agent.improvement.refused` record (`invalid-category`,
  `invalid-confidence`, `empty-field`, `field-too-long`, `session-limit`), and the session continues
  either way. Both records fire whether or not payload telemetry is on, because offering the tool is
  the consent to put model-authored text in the log. A suggestion changes nothing: no instruction,
  skill, limit, or grant moves because a model asked. Embedders read them back from
  `PromptOutcome.suggestions`.
- `broker_peer_unmapped` warns with the peer UID behind every `unauthenticated` refusal,
  which the wire answer deliberately withholds. It is what a broker whose `identities`
  omit its own UID has to show for a pod that never becomes ready, since `dekopon-brokerd
  probe` authenticates as that UID.
- Added `.github/scripts/test_render_homebrew_formula.py`, which renders a formula through
  the entry point the tap workflow invokes and pins that `bin.install`, the caveats table,
  and the smoke test name exactly the executables Dekopon ships, with no stale count word
  surviving. It runs in the `package crates` job and is a `FULL_CI_INPUTS` path, so
  editing it cannot select zero lanes.
- The `helm chart` job now renders a broker configuration whose identities map only UID
  65533 and asserts the chart refuses it, so the requirement that a broker's identities
  map its own probe UID cannot regress into a pod that starts and never becomes ready.

- Added two gateway conventions that carry bytes between a capability and a chat conversation
  without putting them in the model transcript, each an owner-authored route opt-in. `routes[].providerAttachments.maxPerReply`
  lets a session deliver the attachments an authorized capability produced: a successful result's
  reserved top-level `attachments: [{mediaType, base64}]` is stripped by the session's broker leg, each entry validated as a PNG of at most 8 MiB against
  the per-reply ceiling, and the key replaced with `attached: [{mediaType, bytes}]` so the shell and
  the model see metadata only. `routes[].chatAssetInputs` lists the capabilities whose input may name
  one of the conversation's own attachments as `chat-asset:<N>`; the leg expands each marker to a
  `data:<mime>;base64,…` URL before the proposal is submitted, under three bounds that are all
  separate from the model's own `fetch_chat_asset` allowance: three expansions and 8.5 MiB decoded per
  invocation, and twelve expansions per session, since expansion happens before the broker authorizes
  anything. Image media types only, both ways. A capability absent from `chatAssetInputs` keeps such a string
  verbatim and decides for itself. Refusals never fail a script: the result carries `attached: []`
  plus one fixed gateway sentence, and the cause is audited as `agent.provider_attachment.refused`
  (`route-disabled`, `invalid-encoding`, `unsupported-media`, `too-large`, `per-reply-limit`) or
  `agent.chat_asset_input.refused` (`unknown-asset`, `unsupported-media`, `per-invocation-limit`,
  `session-limit`, `byte-budget`, `unavailable`); a refused marker submits no proposal and the model
  reads that the *gateway* refused before the broker saw anything. Attachment bytes never enter model messages, conversation history,
  telemetry payloads, broker protocol, evidence, or audit.
- Every broker decision is now a structured log record inside the caller's trace. `dekopon-broker`
  emits `broker.decision` and `broker.execution` on the `dekopon_broker::audit` target at all four
  append sites — a denial, an allow, a failure after authorization but before the provider ran, and
  the terminal outcome — from inside `broker.authorize` or `broker.execute`, so the console JSON
  formatter and the OTLP log bridge each stamp the live W3C trace and span ids on it without the
  broker crate linking any telemetry SDK. The record carries `policy_ids`, `policy_digest`,
  `policy_revision`, `secret_sink`, and the sanitized `HttpCallEvidence` array, so a complete trace
  says which policy authorized a write. It is metadata-only: `secret` and `credential` are the
  symbolic names owner configuration already holds, and no HTTP path, query, header, or body
  appears. With no `telemetry` block the stdout line still names the caller's trace, through the
  `trace` field of the enclosing `broker.invocation` span the JSON formatter renders.
- `dekopon-brokerd` installs the OTLP log bridge alongside its span layer, from the same
  `telemetry` block and over the same crate set, so a configured receiver gets the audit records and
  not only the spans that produced them. `dekopon_telemetry::optional_logger_provider` mirrors
  `optional_tracer_provider`: an exporter that cannot be built disables log export and says why on
  stderr rather than keeping the broker from starting.
- `ChatScopeClaim::is_canonical_shape` decides the per-transport channel and conversation grammar
  once, in `dekopon-broker-protocol`. `dekopon-broker` carried a byte-identical copy of that shape
  function, its five service predicates and two lowercase helpers; both the broker's chat-grant
  validation and its `ExternalSubject` correlation now call the protocol method, so the layer that
  admits a scope and `DeliveryIdentity::is_canonical_for`, which already sat on those predicates,
  can no longer drift into disagreeing about which Slack timestamp, Telegram topic or WhatsApp
  triple is canonical. Behaviour is unchanged — the copies were identical when merged.
- The broker host links a wall clock: the `dekopon:clock/wall@1.0.0` import, one
  `now-unix-millis` function published as the `dekopon:clock@1.0.0` WIT package. It is the clock a
  provider reads with no grant, during an authorized `invoke` only; a read during `describe` or a
  command run traps and fails as `DescribeUsedHostImport` or `RunCommandUsedHostImport`, so a `date`
  word proposes from `run-command` and reads the time when invoked. Each read emits
  `provider_clock_read` with `unix_millis` inside `provider.invoke`. The new
  `dekopon-provider-clock` crate is the Rust guest binding, and the `clock-probe` fixture is its
  conformance test and an in-tree `date` word. Before this, only a provider holding a durable-files
  storage grant could read the time, through `wall-time-ms`.

### Changed

- Service run functions return unit on clean shutdown.
- Rust 1.98.1 is both the toolchain and the MSRV (was `stable` and 1.89.0), and the component stack
  moves with it: Wasmtime 48.0.2, wit-bindgen 0.62.0, and wasm-tools 1.259.0, with every
  repository-owned provider fixture rebuilt on that stack. `dekopon-provider-sdk`'s `host` feature
  now takes Wasmtime 48 types. No workflow or script repeats a version: they live in
  `rust-toolchain.toml`, the manifests, `ci/toolchain.env`, and `deny.toml`, each under a comment
  listing what moves in lockstep. CI runs the workspace suite once as `test (Rust)`, replacing
  `workspace tests (stable)` and `test (Rust 1.89.0)`, and adds a native Linux ARM64 lane for the
  broker-host component tests.
- Exported telemetry now always carries what `telemetryPayloads` used to gate: `input` on
  `broker.authorize` and `provider.invoke`, `url.full` on `http.request`, and the
  `agent.model.prompt`, `agent.model.answer`, `agent.tool.script`, `agent.tool.output`,
  `gateway.message.received`, and `gateway.session.cache_key` log records. A storage-backed
  authorization keeps its blind span for now.
- `shell.command` spans record the command word a script actually ran — a model-authored shell
  function's name and a word that resolved to nothing included — and every command word gets its
  `INFO` span however many one run executes, so a runaway loop is exported in full rather than
  truncated at 256. Both daemons' OTLP filters already admitted `dekopon_shell=trace`, so the cap
  never reduced export volume; it only hid spans from the local console. Argument *values* are still
  recorded as a count: a `curl -d` body is secret bytes wearing argv's clothes, and that exclusion is
  goal 1's rather than the retired gate's.
- One trace, one identifier. `dekopon_core::TraceId` is now the W3C trace identifier — sixteen
  bytes, thirty-two lowercase hexadecimal digits, all-zero refused — rather than a free-form Dekopon
  identifier minted beside it. `traceParent` is mandatory and no longer an `Option` on
  `InvocationRequest` and `DeliveredTurnRequest`, their separate `trace` field is gone, and the
  broker sources both its audit records and its spans from the one field: `null`, an omitted key,
  and a malformed value are all decode failures now. A client that exports no telemetry still sends
  a trace — `tracing-opentelemetry` attaches its layer only when an OTLP exporter is configured, so
  a non-exporting process has no span context to read at all, and `dekopon_agent::session_trace_parent`
  mints one from OS entropy rather than leaving a decision record no operator can find. A minted
  context sets `sampled`, which instructs the receiver rather than describing the sender: under the
  SDK default `ParentBased(AlwaysOn)` an unsampled parent would make every broker span beneath it
  non-recording, silencing an exporting broker behind a non-exporting gateway. `IdSequence` is re-rooted on that trace and both of its fallible constructors are gone:
  `IdSequence::for_session()` replaces `IdSequence::new(prefix)`, `trace()` returns a `TraceId`,
  `next_invocation()` is infallible, and an invocation identifier is `<trace>-<counter>`, so a
  session's calls are still recoverable by prefix — by the same trace the gateway's own spans carry.
  `BrokerLeg::connect` lost its `trace_prefix` argument and `BrokerLegError::SessionIdentifier` went
  with it.
- The WhatsApp subscription-verification query is decoded by `form_urlencoded::parse` instead of a
  hand-written percent decoder. The 512-byte per-field bound and the duplicate-key refusal that keep
  the echoed `hub.challenge` contained are unchanged, as is the constant-time `hub.verify_token`
  comparison. Strictness is what moves: a malformed escape such as `%zz`, a non-UTF-8 byte, and a
  field with no `=` used to fail the parse outright and now survive as literal text, `U+FFFD`, or an
  empty value. None of them can reach the response — such a `hub.mode` is not `subscribe` and such a
  `hub.verify_token` fails the comparison — so the request still ends in 403, one step later.
- `ChatReplier::reply` answers `Result<(), TransportError>`, and the crate-private `DeliveryReceipt`
  it used to return is gone. That value was an opaque redacted string whose one reader asked a
  boolean that was true by construction: every constructor built it from a non-empty channel or
  message id. Each transport's echo-back check on the service's answer decides `Ok` against
  `TransportError::Response` exactly as before — Slack's channel and canonical `ts`, Telegram's
  chat, thread, positive `message_id` and `photo` array, Discord's snowflake message and attachment
  ids, WhatsApp's canonical message id — and a reply that reached the chat only in part is still
  `TransportError::PartialDelivery`, never success. Nothing about redaction changes; the string
  carried channel and message ids, never tokens.
- Provider storage applies writes per host call through a direct invocation handle, with namespace, key, quota and private-file isolation retained. Failed invocations can leave completed writes; there is no invocation rollback, crash recovery or automatic generation collection.
- Durable files are sized by `statat` instead of a full-file in-memory mirror. A positional write,
  truncate, remove, or rename no longer loads the file it changes, which redefines what
  `maxReadBytesPerInvocation` bounds: the bytes an invocation pulls into memory — each positional
  read or JSONL chunk charges the length it requests, and a JSONL append or replacement charges the
  one working copy it loads — while durable-file mutations charge it nothing and stay bounded by the
  write budgets, `maxFileBytes`, and `maxNamespaceBytes`. Before this, a durable-files invocation
  that touched a 16 MiB SQLite database exhausted the default 16 MiB read budget on the first write,
  before the guest read a byte; a database larger than that budget is now writable, truncatable,
  renameable, and removable under it. Nothing needs lowering at upgrade: the ceiling on bytes
  reaching a guest is unchanged and the host's own peak allocation per invocation falls, so this
  release adds no `docs/upgrading.md` step.
- OTLP smoke CI exercises a real broker/gateway local turn with a stub model and authorized provider. Daemon JSON stdout includes valid active native trace/span IDs; smoke-only shipping verifies independent remote correlation and redaction without a production log exporter.
- `dekopon-brokerd probe --socket <path>` performs a bounded owner-authenticated health check; chart broker probes use it without loading credentials or telemetry.
- The ChatGPT subscription client sends `user-agent: dekopon/<version>` on every model request;
  that header named the retired `dekopon-run` binary before.
- `dekopon-brokerd` may now depend on `dekopon-model`, and the CI boundary gate that forbade it was
  narrowed to `dekopon-(agent|shell|process|config)`. The broker reaches exactly one item across that
  edge — `dekopon_model::chatgpt::CredentialFile` — because a second implementation of the refresh
  sequence is a second way to revoke a token family. The gateway's exclusion of every privileged
  broker crate is unchanged.
- `dekopon-brokerd`'s credentials file now reports every problem it finds in one refusal instead of
  the first: a malformed name, a duplicate name, a field the entry's `kind` prohibits, and a field it
  requires are all listed together. `CredentialsError::InvalidName` and
  `CredentialsError::InvalidCredential` are replaced by `CredentialsError::Invalid { problems }`. The
  per-kind field rules are new enforcement — `bearerToken` refuses `authFile`, `chatgptSubscription`
  refuses `secret` and `scheme` — and no existing valid file changes meaning.
- `dekopon_model::chatgpt` grew `CredentialFile`, `ResolvedCredential`, and `RefreshOutcome`, and
  `ChatGptCodexModel` is now a thin consumer of them rather than a second copy of the refresh
  sequence. A refused token request is `ChatGptError::TokenRefused { status, code, detail }` carrying
  the OAuth `error` code as a field, because a caller classifying a retired family against a transient
  outage must not have to re-parse a rendered message. `ChatGptAuthStatus` gained `expires_at`.
- `dekopon-shell`'s `CapabilityInvoker::run_command` replaces `resolve_command`: it receives the
  piped value rendered as text (strings verbatim, other values as compact JSON) and answers with a
  `CommandRun` — a capability proposal authorized and charged like a direct call, text the provider
  rendered itself (help, a version, a usage error) written to the shell's stdout and diagnostic
  streams at the provider's own exit status and charging no capability call, or a decline
  reported as a usage error at exit `2`. The scripting tool's description now tells the model to
  run `<word> --help` for a provider command word's subcommands and flags. `dekopon-agent` and
  `dekopond` forward the new method, and the broker leg carries it over the new `runCommand`
  operation with the piped value.
- `OutboundReply` carries `images: Vec<GeneratedImage>` instead of one optional image, and every
  transport loops over it: Slack makes one external upload per attachment with the answer text as the
  first upload's `initial_comment`, Discord posts every attachment on the first message, Telegram
  sends one `sendPhoto` per attachment with the caption on the first, and the local transport's
  `images` array carries them all. A text-only reply is byte-identical on every transport, and
  WhatsApp still refuses an attachment it has no media upload for. `GeneratedImage::filename` now
  takes the attachment's position in the reply, so two files in one reply do not arrive under one
  name. `dekopon-agent` reads the `attachments` result shape through a private type of its own — the
  convention is a documented JSON schema rather than a shared Rust type, since a provider ships from
  its own repository against its own pinned SDK version — and gains a `base64` dependency.

- The broker protocol gains `runCommand` (`BrokerRequest::RunCommand`, with an optional `stdin`),
  answered by `BrokerResponse::CommandRun` carrying the guest's own `CommandRunOutcome` — a
  proposal, rendered text with its exit status, or a decline with the provider's stable code and
  message, which now rides the wire beside the message. `BrokerClient::run_command` and
  `RequestEnvelope::run_command` replace their `resolve_command` forms, which are gone,
  `Broker::run_command` replaces `Broker::resolve_command` and threads the piped value to the
  guest, and `dekopon-brokerd` answers both operations: `runCommand` with the
  outcome intact and the legacy `resolveCommand` with rendered text degraded to a decline carrying
  the text, so an older client keeps working against a newer broker for one release while a newer
  client's `runCommand` reaching an older broker is refused `invalid-request`. The piped value is
  bounded by the frame ceiling on the client and by the host's `maxInputBytes` on the broker.
- `dekopon-broker-host` renamed its command-word errors around the new export:
  `MissingResolveCommand` is `MissingCommandExport`, `ResolveCommandSignature` is
  `CommandExportSignature`, `ResolveCommand` is `RunCommand`, `InvalidCommandResolution` is
  `InvalidCommandRun`, and `ResolveCommandUsedHostImport` is `RunCommandUsedHostImport`, beside
  the new `CommandInputTooLarge`; `UnknownCommandWord` keeps its name. Their messages say a
  command word was run, not rewritten; an exhaustive match on `BrokerHostError` must name them.
- The scripting tool's description now tells the model when to reach for the tool and to write a
  job as one script; the exact JSON a `--kebab-case` flag becomes (a value reading as a number,
  `true`, `false`, or `null` is sent typed, anything else as a string, a bare flag as `true`);
  what each exit code means and what to do next (127 is `cap --list`, 126 a refusal to report, 2
  names its cause, 124 the deadline); that truncated output keeps its head and tail with a marker
  giving the total line count; that scripts share nothing but the conversation; and that skills,
  attachments, and configuration are not files. The refusal list and the four differences from
  bash are unchanged, and a test pins every promised exit code and message to the interpreter.
- `dekopon-agent`'s `PromptOutcome` gains `suggestions`, and `PromptError` gains
  `MissingSkillName`, `UnexpectedSkillArguments`, and `InvalidSuggestion` (telemetry kinds
  `missing-skill-name`, `unexpected-skill-arguments`, `invalid-suggestion`), which end a session
  as every other malformed tool call does; an exhaustive match downstream must name them.
- `dekopon-agent` now depends on `dekopon-config`, for the loaded `Skill` a session shows a model,
  and `dekopon-agent` and `dekopond` now also depend on `dekopon-process`, for the node each broker
  command run executes in and the cancel signal a gateway session hands it. Neither is a broker
  crate: the two opposite-direction `cargo tree` gates keep every broker crate out of `dekopond`
  and every agent, shell, model, process, and config crate out of `dekopon-brokerd`.
  `dekopon-core` gains `SkillId`, `SkillIdError`, and `MAX_SKILL_NAME_LENGTH`, and
  `dekopon-protocol`'s `AgentSpec` gains `skills`, absent from serialized output when empty.
- The broker socket-safety rule now has one definition. `dekopon-broker-protocol` exports
  `secure_socket_parent`, `secure_socket`, and `ipc_socket_mode`; `dekopon-brokerd` validates the
  parent, selects the socket mode, and checks the bound socket through them, and the unprivileged
  client applies both predicates to owner-only `0600` sockets as well as shared `0660` ones. The
  client therefore refuses every socket whose parent the broker would refuse to bind; only the
  broker additionally walks that parent's ancestors.
- Documentation states the constitution — three goals in priority order, the non-goals, and the
  invariants — in `docs/design.md`, drops release narrative, and distinguishes live mechanisms from
  their planned retirement. It preserves broker-owned image generation and ChatGPT refresh, and
  marks `credential`/`credentialByAgent` bindings as planned replacements by public DRNs throughout
  their documentation. The [migration requirements](docs/design.md#legacy-credential-bindings)
  preserve per-agent isolation, destination binding, refresh, and native injection; no runtime or
  configuration migration is implemented by this documentation change.
- Every `dekopond` chat transport and the OTLP/HTTP exporter refuse an ambient proxy. Slack, Discord,
  Telegram and WhatsApp build their one client from `transport::credential_client`, which sets
  `no_proxy()`, refuses redirects, disables reqwest's protocol-NACK replay, and takes the caller's
  deadline; Discord keeps its user agent and Slack's separate `client()` is gone.
  `dekopon-telemetry`'s blocking OTLP client sets `no_proxy()` too. An exported `HTTPS_PROXY`,
  `HTTP_PROXY` or `ALL_PROXY` therefore carries no Slack app or bot token, Discord or Telegram bot
  token, WhatsApp Graph access token, or `OTEL_EXPORTER_OTLP_HEADERS` ingest header through a host
  nobody named to Dekopon. There is no field or flag to opt back in: a chat service reachable only
  through a proxy is unreachable, and a collector reachable only through one stops receiving spans
  and log records — which, because audit is one log record per broker decision, is audit lost.
- `hostLimits.maxTotalMemoryBytes` defaults to 256 MiB instead of being unset. Per-store limits
  bound one invocation and nothing bounded all of them together, so the effective aggregate was
  `serverLimits.maxConnections` × `maxMemoryBytes` — 4 GiB at the defaults, a ceiling the container's
  OOM killer enforced rather than the broker. The new default is four concurrent stores at 64 MiB
  each: a fifth is refused as a resource failure instead of growing the process. The explicit-config
  path is unchanged, `maxTotalMemoryBytes: null` restores the unbounded behavior, and the chart
  already set 256 MiB itself.
- The OTLP export queues are bounded deliberately rather than by the SDK's defaults: 1024 spans and
  256 log records, exported in batches of 256 and 64. The defaults were 2048 records per queue with
  no byte ceiling anywhere in `opentelemetry_sdk`, and under goal 2 a single log record carries a
  prompt, a model answer, or a whole script's 256 KiB of output — a 512 MiB worst case per queue, the
  largest unbounded buffer in either daemon. The SDK offers no attribute-value length limit, so this
  is a record count and nothing more; the log queue is the tighter of the two because that is where
  the bytes are, and the span queue keeps four drains of headroom because the constitution says a
  span is never dropped.
- `dekopon_core::Redacted` renders the constant `[REDACTED]` instead of a marker padded to the
  replaced value's character width, and below ten characters it no longer degrades to a row of
  asterisks. The padding kept a record's column alignment and paid for it by publishing how long
  the secret was, which narrows down an issuer or a credential class — the one fact a redacted
  field has no reason to carry. `redaction_marker(length)` keeps its signature and ignores its
  argument, so `dekopon-console` builds unchanged; the new `dekopon_core::REDACTION_MARKER` is the
  constant itself. Any log, span, or serialized record that quoted a marker's width now reads
  `[REDACTED]`.
- A corrupt provider-storage namespace is reset by the invocation that finds it. A grant that finds
  the authority pointer undecodable, the generation it names missing or misshapen, or a stray entry
  in that generation's `data/` rotates the namespace to a fresh, empty generation — a stable
  namespace first renames its generation aside under a new token — logs `storage_namespace_reset`
  with the base, both generations, the failed check and the path, records `storage.reset = true` on
  `broker.execute`, and fails that one invocation with `storage-corrupt` and the message "storage
  for this conversation was corrupt and has been reset; retry". The next call runs on the empty
  generation; the old one stays on disk. Corruption in the base's own shape — a symlink, a hard link,
  or a wrong mode anywhere under it — is not reset and fails each grant naming the entry.
  `StorageHostError::Corrupt` carries `namespace`, `generation`, `path` and `reset`, `CorruptLayout`
  carries `path`, and `RootIo`, `UnsafeRoot` and `CorruptLayout` print their path.
- **Breaking: provider storage starts empty.** Every storage name and commitment is now an unkeyed,
  domain-separated SHA-256, so every namespace directory name changes, and a root initialized under
  the namespace key is refused at startup as a corrupt layout: its `layout` still carries
  `keyCommitment`, and its `quarantine/` is outside the root allowlist. Stop the broker, move the
  root aside, and start on an empty one; stable and authority-bound namespaces alike start over.
  Commitments on storage audit records and dedup entries are written `sha256:` instead of
  `hmac-sha256:`, and the authority pointer is `{apiVersion, authority, epoch}` without a `mac`.
  `broker.execute` storage spans carry `storage.namespace`, the base directory token, so a trace
  leads to its conversation's directory. See [`docs/upgrading.md`](docs/upgrading.md).
- The native HTTP host's refusal of a response that carries its credential is now the credential
  echo check, and its message reads `credentialed response echoed the credential` instead of
  `credential-bearing response reflected protected material`. That text is what an operator reads
  in `error.message` on the `http.request` span and the `accounting.http.request` record, and what
  the provider component receives in `http-error.message`. The responses it refuses and the 16-byte
  floor are unchanged.

### Removed

- **Breaking.** Removed the `idempotency` classification end to end: the
  `dekopon_capability::Idempotency` enum, the `idempotency` field on a provider manifest capability
  (`dekopon-provider-sdk`) and on a broker `constraintSets` entry, the `context.idempotency` Cedar
  attribute and its schema declaration, the `idempotency` field on the `broker.execution` audit
  record, and the field in `inspect_agent_config`'s effective capability view. Idempotency,
  exactly-once, and duplicate-effect defense are [non-goals](docs/design.md#non-goals); `effect` and
  `risk` are untouched and still matched byte for byte against the loaded manifest.
  `outcome-unaudited` — "this may have executed and was not recorded" — is an outcome class, not
  retry machinery, and stays. Constraint sets decode with `deny_unknown_fields`, so a retained
  `idempotency:` line is a startup refusal, and a Cedar policy reading the retired attribute no
  longer validates; strip both from `broker.yaml`, `policies.cedar`, and chart values before
  upgrading. For one release `dekopon-provider-sdk` accepts and drops the field in the manifest a
  component returns, so an already-built out-of-tree component keeps loading; its Rust source still
  changes, which makes this a semver-breaking change for the published SDK. Removing the field also
  removes one byte from the canonical authority surface, so every retained storage namespace under
  the default `authority-bound` continuity re-keys to a fresh generation exactly once on upgrade —
  durable files and chat memory recorded before it are no longer addressed. See
  [`docs/upgrading.md`](docs/upgrading.md).
- **Breaking configuration change.** The on-disk audit sink is gone. The audit record is the
  `broker.decision` or `broker.execution` log record the broker emits inside the caller's trace: on
  stdout as JSON always, and as an OTLP log record when `telemetry` names a receiver. Losing the
  exporter loses audit, which is the constitution's accepted consequence; a deployment that wants
  audit past a pod restart configures `telemetry`. `auditPath` and `serverLimits.auditMaxLineBytes`
  are unknown fields now, so a `broker.yaml` that still names either refuses startup naming the
  field — as do `checkpointPath`, `checkpointLockPath`, and `serverLimits.auditMaxRecords`, the
  keys of the hash-chained audit and its checkpoint sidecar, which went with the chain verification,
  replay restoration from disk, and the `audit verify` command. Removed from `dekopon-broker`
  (semver break): `FileAuditLog`, `FileAuditError`, `DEFAULT_MAX_AUDIT_LINE_BYTES`, `AuditRecord`
  and its `sequence` ordinal, and `AuditError::{Poisoned, RecordTooLarge, SequenceOverflow,
  Serialize, Io}`; `AuditLog::append` returns `()`, `InMemoryAuditLog::records` returns the events
  in append order, `TraceOnlyAuditLog` is a unit struct, and `libc` is no longer a dependency. From
  `dekopon-brokerd`: `BrokerdAuditLog` and `BrokerdError::Audit`. An existing `audit.jsonl` is inert
  and may be deleted; see [`docs/upgrading.md`](docs/upgrading.md).
- **Breaking configuration change.** The `telemetryPayloads` gate and every metadata-only telemetry
  mode are gone. `telemetry.telemetryPayloads` is removed from both daemons' configuration, and both
  sections are `deny_unknown_fields`, so a daemon started on a file that still carries the key
  refuses to start and names it — see [`docs/upgrading.md`](docs/upgrading.md).
  `dekopon_core::telemetry_payloads`, `set_telemetry_payloads`, and the module behind them go with
  it, as do the shell's `<withheld>` command-word placeholder, its 256-span INFO cap
  (`MAX_TRACED_COMMANDS`, `SpanLevel`), the `shell.script.commands_traced` counter that measured that
  cap, and the `capability.namespace` attribute that only repeated the prefix of a word now recorded
  in full. Dekopon is the operator's agent system and a run has to be reconstructible from the
  operator's telemetry store, so a mode that withheld half the trace served nobody
  ([goal 2](docs/design.md#constitution)). What telemetry excludes is unchanged and was never gated:
  secret bytes, the gateway's own credentials, and HTTP request and response headers and bodies
  never reached a span and still do not.
- The separate Dekopon trace identifier: the `trace` field on `InvocationRequest`,
  `DeliveredTurnRequest`, `ProposedInvocation`, and `AuthorizedInvocation`'s serialized proposal now
  holds the request's W3C trace id instead of a second, independently chosen one, and nothing mints
  a Dekopon-native trace any more (goal 2, "one trace, complete").
- Deleted the broker's replay ledger: `ReplayLedger`, `BrokerLimits::max_replay_ids`
  (`brokerLimits.maxReplayIds` in `broker.yaml` and the chart, now rejected as an unknown field),
  `DEFAULT_MAX_REPLAY_IDS`, `BrokerError::ReplayLedgerFull`, and the `replayed-invocation` refusal
  reason. Duplicate-effect defence is a [non-goal](docs/design.md#non-goals). Two behaviours go with
  it: a resubmitted invocation identifier is authorized and executed again instead of being denied,
  and a redelivered turn can be recorded into chat memory twice, because `recordDeliveredTurn` was
  gated by the same reservation. Decision identifiers `allow-{id}`/`deny-{id}` derive from the
  invocation identifier and can now collide between a first call and its resubmission; the audit
  record is still one row per decision. The invocation identifier itself is unchanged — it binds an
  attestation to the proposal it travels with and names the call in audit. `capacity-exhausted`
  survives for the bounded in-memory audit log.
- **Breaking configuration and API change.** The catalog's `Capability` and `Provider` document kinds
  are gone, and with them the load-time cross-reference validator between an agent's declared names
  and those documents. Nothing ever consulted them at runtime: the capability surface a session
  reaches is the broker's answer under that agent's attestation, built from the provider manifests
  it loaded and the `constraintSets` policy allows, and the broker never links `dekopon-config`. A
  catalog carrying either kind now refuses to load, naming the kind and the upgrade rather than
  reading as an unknown-kind typo; delete both kinds of document, and nothing else changes. Removed
  from `dekopon-protocol` (semver break): `Capability`, `CapabilitySpec`, `CapabilityStatus`,
  `Provider`, `ProviderSpec`, `ProviderStatus`, `AgentList`, `CapabilityList`, `ProviderList`, the
  shared `Kind` enum, and every `*ListKind`/`CapabilityKind`/`ProviderKind` discriminator; `AgentKind`
  remains, and the crate no longer depends on `dekopon-capability`. Removed from `dekopon-config`
  (semver break): `CatalogSnapshot`, `LocalCatalog::snapshot`/`capabilities`/`providers`/
  `capability`/`provider`, and the `CatalogProblem` variants `MissingCapability`, `MissingProvider`,
  `UnlistedAgentProvider`, and `UnreachableAgentProvider`, against one new `RemovedKind`. `dekopond`
  loses its startup check that a route's `chatAssetInputs` names a capability the catalog declares —
  the only in-tree reader of a `Capability` document — because the broker's startup listing is
  filtered to the gateway's own peer context and would refuse names an agent can legitimately
  propose. A misspelled `chatAssetInputs` entry now silently leaves the marker unexpanded. An
  agent's own `capabilities`, `providers`, `policyProfile`, `status`, and `metadata.labels` are
  still decoded and still read by nothing.
- `dekopon-broker-host`'s `BrokerHostMetrics` and `BrokerHostStats`, and
  `BrokerProviderRegistry::metrics`. Thirty-six process-local atomics counted compilations, stores,
  instantiations, invocations, fuel, limiter requests, and HTTP and storage byte totals; nothing in
  the broker, the daemon, or any consumer ever read a snapshot, and no exporter published one, so
  the counters described work only to a debugger. The facts they were the only record of now ride
  the spans an operator already reads: `provider.describe` — a new span for the startup manifest
  call — `provider.run_command`, and `provider.invoke` each record `stores` and `instantiations`,
  both `1` on a healthy operation, absent when the operation was refused before a store existed.
  The same three spans record `fuel.consumed`, the Wasm instructions the guest burned, read back
  from the store as the supplied ceiling minus what Wasmtime says remains. HTTP byte totals were
  already on `http.request` and in `HttpCallEvidence`; storage counts were already in
  `StorageEvidence`. Nothing the atomics were the only record of is lost.

- **Breaking:** `dekopon-broker-host`'s seven `#[deprecated(since = "0.12.0")]` re-exports of
  `dekopon_provider_sdk::host` constants — `DEFAULT_MAX_MEMORY_BYTES`,
  `DEFAULT_MAX_TABLE_ELEMENTS`, `DEFAULT_MAX_INSTANCES`, `DEFAULT_MAX_TABLES`,
  `DEFAULT_MAX_MEMORIES`, `DEFAULT_MAX_INPUT_BYTES`, and `DEFAULT_MAX_OUTPUT_BYTES`. 0.12.0 moved
  them to the SDK and promised the old paths for one minor cycle; this is that cycle closing on
  schedule, not an expiry already past. Import them from `dekopon_provider_sdk::host`, which is
  where 0.12.0's deprecation note already pointed. `HARD_MAX_PROVIDER_COMPONENT_BYTES` and the
  `DEFAULT_MAX_HTTP_*` constants are this crate's own and stay.

- `dekopon-broker-host`'s recursive component interface summarizer:
  `ComponentInterfaceItem`, `LoadedProviderMetadata`'s `imports`, `exports`, and
  `interface_truncated` fields, and the bounded walk over Wasmtime's component type behind them.
  145 lines rendered every import, export, nested instance member, and core-module export of every
  loaded component into a tree with its own item and depth budgets, and no caller ever read one:
  the broker reads `artifact_sha256`, the provider manager reads `artifact_bytes`,
  `artifact_sha256`, and `manifest`, and nothing read an interface. Nothing is lost with it. The
  refusal of generic WASI comes from the linker, which exposes only `dekopon:http@1.0.0` and
  `dekopon:storage@0.1.0` and fails an unknown import before execution; the proof that a provider
  declaring command words can actually run one comes from `check_command_export` reading the
  component's own type; and the digest-pinned lock check compares length, SHA-256, and provider ID
  at the same read the compiler consumed. `identify_bytes` and the SDK's `item_kind` and
  `function_signature` stay.

- Removed the SDK host module's effect gate, retired with `dekopon-provider-host`. A semver break in
  the published `dekopon-provider-sdk`: `host::validate_manifest` takes only the manifest, and
  `ManifestRejection` is a struct with a public `message` rather than an enum, because
  `UnsupportedEffect` was its other variant. The only host left never gated on an effect — policy
  authorizes one per invocation — so the parameter had one caller passing `None`. For the same
  reason `host::ConflictWording`, `ProviderConflicts::wording`, and the argument to
  `ConflictScan::new` are gone: one host means one wording, and the conflict report itself is
  unchanged — every reserved-word and duplicate collision in a provider set, reported at once,
  fatal at boot.
- Removed the shell's `getopts`. Nothing calls a function here with flags — a model authors both
  the caller and the callee, and it writes `f "$x" "$y"` — so a flag parser for the one caller that
  already knows the argument order was a bash habit rather than a need. `$1`, `$@`, `$#`, and
  `shift` remain, and `OPTIND`/`OPTARG` are now ordinary variables nothing writes.
  `dekopon_core::RESERVED_COMMAND_WORDS` loses `getopts` too, so a provider may claim that word.
- Removed the shell's `date` builtin and the `Limits::allow_clock` opt-in that gated it, along with
  `DEFAULT_ALLOW_CLOCK`. The gate was never set by any embedder, so no session could read a clock,
  and the refusal it produced named a `--shell-allow-clock` flag that never existed. A script that
  asks the time now gets the "command not found" an ungranted capability gets.
  `dekopon_core::RESERVED_COMMAND_WORDS` loses `date`, which is visible to provider authors: a
  provider may now claim `date` as its own command word, the way `gh` did once its builtin went.
- Retired the `dekopon`, `dekopon-webui`, `dekopon-run`, and `dekopon-provider-host` crates. Only `dekopond` and `dekopon-brokerd` ship as binaries; shared agent, shell, model, SDK, and broker libraries remain. Recorded-session listing, transcript reconstruction, and model replay went with the runner, out of `dekopon-agent` as well; live agent tools and telemetry are unaffected. Published versions are not recalled or yanked; publication and a later independent console repin remain follow-ups.
- Retire the broker web UI, its listener configuration, and gateway inventory/token reporting; daemon traces, model accounting, and provider execution remain.
- Retired the standalone catalog CLI and package; model-account login, status, logout, and guarded credential export now live in `dekopond auth chatgpt`, without gateway configuration or startup.
- Removed the gateway's own image-generation meta tool. The `generate_image` model tool, the
  `imageGenerator:` gateway block, the `routes[].imageGenerator` flag, `dekopon-model`'s
  `image` module (`OpenAiImageGenerator`, the `ImageGenerator` trait, `ImageGenerationError`), and
  the audit events `agent.image_generation.refused` and `accounting.model.image_generation` are all
  gone, and the gateway holds no image credential at all. Generating an image is a provider effect
  like any other external write: Cedar-governed, audited by the broker, and delivered through the
  route's `providerAttachments` opt-in above. `dekopon-agent`'s `GeneratedImageOutput` is now
  `attachment::ReplyAttachments` beside `attachment::GeneratedImage`, and `PromptError` loses
  `MissingImagePrompt`, `UnexpectedImageArguments`, and `ImagePromptTooLarge`. A configuration that
  still names `imageGenerator` refuses startup with the unknown field's name; see
  [`docs/upgrading.md`](docs/upgrading.md).
- `dekopond auth`'s `-o wide` output format. It rendered the same arm as `table` and produced
  byte-identical output — the "additional fields" its help text promised never existed, because
  auth status has four fields and the table already shows three of them. `-o table` remains the
  default; `json`, `yaml`, and `name` are unchanged. A command line still passing `-o wide` is now
  refused by argument parsing with the accepted values named.
- `dekopon-shell`'s `ast`, `lexer`, and `parser` modules are private, and `ParseError` no longer
  re-exports from the crate root. They were semver-committed API no consumer imported — the
  interpreter's own front end, published only because the modules were declared `pub`. A script
  still reaches the caller as a `ScriptOutcome`; a syntax error is still the rendered
  `dekopon-shell: syntax error: ...` line on its output, which is the shape every consumer
  actually reads. The grammar is now free to change without a major version.
- Removed the provider-storage namespace key. `storage.namespaceKeyPath` is gone from broker
  configuration and refused by name; the chart's `providerStorage.existingKeySecret`,
  `existingKeySecretKey`, `keyDir`, and `keyFileName` are refused at render, and the key copy, its
  tmpfs, and its projected Secret are gone from the pod. `StorageHost::open` takes the root and the
  limits, and `resolve_namespace_key_path` and `StorageHostError::{KeyIo, UnsafeKeyFile,
  InvalidKeyFile, KeyMismatch}` are gone. The key was a MAC over one pointer file that only the
  broker's own UID or root could write, and it kept chat scope unguessable to an operator who can
  already read the root; neither serves a goal. Remove the key Secret once the root is moved aside.
- Removed namespace quarantine and startup namespace validation. Provider-storage startup checks
  the root — ancestors, key, `layout`, `writer.lock` — and makes one quota walk; it no longer
  validates every namespace, and nothing is renamed into `quarantine/`. A namespace that will not
  scan in that walk is logged as `storage_root_entry_ignored` and left uncharged rather than
  stopping the broker. `quarantine` left the root-entry allowlist. Delete
  `storage.maxQuarantinedNamespaces` from broker configuration — the
  storage limits object is `deny_unknown_fields` and refuses it by name. Both `chmodat` calls are
  gone: the crate no longer chmods a directory it has classified as untrusted. Hard-link, symlink,
  ownership and mode refusals are unchanged; see [`docs/upgrading.md`](docs/upgrading.md).
- Removed the `schemars` feature from `dekopon-core`, `dekopon-capability`, and `dekopon-protocol`,
  along with its 41 `#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]` derives, the
  `schemars` workspace dependency, the one test that called `schemars::schema_for!`, and the lint
  job's `cargo check -p dekopon-core -p dekopon-capability -p dekopon-protocol --locked` step, which
  existed only to keep the feature-off state compilable. This reverses `891b4a1`, which flipped the
  three crates to `default = []`, added `default-features = false` to the `dekopon-protocol`
  workspace entry, and added that CI step; the feature it made opt-in is now gone rather than
  merely off. Removing a feature from three published crates is a breaking change: a dependent that
  writes `features = ["schemars"]` against any of them no longer resolves, and the resource types no
  longer derive `JsonSchema` for out-of-tree JSON Schema generation. Nothing in the workspace,
  `dekopon-console`, or any provider repository enabled it.

### Fixed

- Policy-world construction reports every reserved and duplicate capability together; gateway startup reports every transport connection failure with its name and cause.
- Slack text replies wait and retry once after HTTP 429, honoring integer Retry-After
  seconds up to 60 (default 5), with a payload-free rate-limit warning.
- `dekopon-brokerd` again refuses to start when configuration names a peer UID the socket
  it is about to bind cannot admit: a private (`0700`) socket parent yields an owner-only
  `0600` socket, so the broker would otherwise start, report healthy through its own
  probe, and leave that peer looping on `EACCES`. The refusal names every unreachable UID
  and the server UID in one message; group-traversable (`0710`/`0750`) parents, which bind
  a `0660` socket, are unaffected.
- The generated Homebrew formula no longer counts executables the tap does not install.
  `.github/scripts/render-homebrew-formula.py` derives its `bin.install` list, the caveats
  count and table, and the `brew test` `--version` checks from one `EXECUTABLES` tuple, the
  way its platform blocks already derive from `OFFERED`; the header sentence says one archive
  carries every executable, so no count ages there at all, and a count with no spelled word is
  a hard error rather than a digit pushed to the tap.
- An OCI provider manifest whose layer descriptor carries a negative `size` is refused with the
  size the registry actually sent. `u64::try_from` fails on a negative value and the arm that
  caught it printed a hardcoded "provider component is 0 bytes" — the one number the descriptor
  did not contain, pointing an operator at an empty-artifact push instead of the malformed
  manifest in front of them. The refusal itself is unchanged.

### Security

- Both legacy credential kinds — `bearerToken` and the `chatgptSubscription` built on top of it —
  are now direct-reflection checked exactly as a DRN-bound credential is. `BoundCredential::bearer`
  built its list of reflection needles empty, so the filter that refuses a response carrying the
  credential protected only the DRN path: an endpoint that echoed the `authorization` header it
  received handed the token back to the provider component and from there to the model, on the
  credential path deployments actually run today. The raw secret is now the needle. The rendered
  `<scheme> <secret>` value is not a second one, because the check is a substring search and every
  response carrying the rendered header already carries the raw secret.
- A `bearerToken` `secret` must now be at least 16 bytes of printable ASCII with no whitespace,
  control or non-ASCII bytes; the broker refuses to start, naming the credential and never the
  value, otherwise. This is what makes the needle above safe to search for: a one-byte or
  phrase-shaped secret used as a substring needle would refuse responses that never carried it,
  turning a weak credential into a silent denial of every call the capability makes. Sixteen bytes
  is below anything an issuer calls a bearer token — a 128-bit value is 22 characters in base64 —
  and the previous rule admitted spaces, so the whitespace refusal is new too. The same floor now
  applies to a DRN-resolved secret on both native sinks, which have no startup to refuse at: a
  resolved value below it fails that invocation as `invalid-material` before the provider runs,
  logging `broker_secret_credential_failed`, rather than becoming a needle short enough to deny
  unrelated responses.
- Every Telegram Bot API failure now renders without its URL. The Bot API puts the bot token in
  each request path, reqwest retains that URL on send and body-read failures and prints it in both
  the `Display` and the `Debug` of its error, and `TransportError` is public, `Debug`, and
  re-exported from a published crate — so an out-of-tree embedder that printed one printed the
  token. Only `getMe` and the shared response decoder stripped it; `getUpdates`, `getFile`, the
  file download and each of its body chunks, `sendChatAction` and its response body, `sendMessage`,
  and `sendPhoto` did not. All ten now build that error through one Telegram-local constructor, so
  a new call site cannot forget. Nothing leaked out of the daemon, which logs `category()` alone.
  Slack, Discord, and WhatsApp send their token in a header, so their URLs remain in the error as
  legitimate trace content.

## [0.12.0] - 2026-08-29

### Added

- Added `dekopon-process`, a small unprivileged Tokio lifecycle seam that runs one typed async
  operation as one payload-free traced task under a self-contained supervisor that keeps joining,
  recording, and delivering it to a required abandonment observer if the outer caller is dropped
  while the owning Tokio runtime remains alive. Normal runner execution keeps that runtime alive.
  `dekopon-run shell` now moves provider loading and the unchanged synchronous interpreter off
  runtime workers as one opaque non-interruptible blocking node. Structured scopes/ports,
  cooperative cancellation, per-stage shell lowering, and provider stdin remain follow-ups
  requiring a real consumer.
- Added public inert secret DRNs and an owner-only private secret map. A broker-backed model may
  propose exact Basic/Bearer use without placing a reference or value in provider JSON/WIT; the
  broker requires ordinary capability policy, a separate exact Cedar `secret.use` grant, and a
  private authority/method/canonical-path/query binding before resolving one invocation-pinned
  snapshot. Current adapters cover strict secure files, Kubernetes projections/API Secret and
  acknowledged ConfigMap values, 1Password Connect, Vault KV v1/v2, AWS Secrets Manager/SSM, GCP
  Secret Manager, and Azure Key Vault. Native rendering, binding-swap refusal, injection bounds,
  and raw/rendered response-reflection refusal keep values out of models, providers, protocol,
  evidence, audit, traces, and errors. Existing implicit per-capability/per-agent credentials remain
  compatible.
- Added an offline provider manager to `dekopon-brokerd`. `provider sync`, `sync --locked`, `list`,
  and `verify` resolve fully qualified exact OCI tag or manifest-digest references, stream the one
  bounded `application/wasm` layer into a content-addressed store, validate the complete proposed
  provider set, and atomically activate a deterministic strict lock. A managed `providerSet` broker
  configuration is mutually exclusive with legacy `providers`; daemon startup remains network-free
  and compares lock digest, length, and provider identity against the exact buffer handed to
  Wasmtime. Registry provenance verification, private registry credentials, SemVer requirements,
  update/remove/prune commands, and container-image staging migration remain follow-ups.
- `dekopon-brokerd audit verify --audit-path <PATH>` verifies a durable audit chain offline, beside
  `provider list|verify`. (#34)
- `grep -E` and `sed -E` accept real regular expressions, compiled by the engine `jq` already links,
  with bounded pattern size and nesting; without `-E` patterns stay literal and an unescaped
  metacharacter is still rejected by name. (#23)
- Durable chat memory is identified by a typed `route:` on each constraint set instead of by
  capability and provider names, so renaming the shipped provider no longer drops the reservation
  and naming a capability `memory.chat.export` no longer gains one. (#12)
- `dekopon-provider-sdk` gained an optional `host` feature carrying the manifest validation,
  conflict reporting, store bounds, and engine construction both Wasmtime hosts share; the seven
  `DEFAULT_MAX_*` constants are deprecated at their old paths. (#14)

### Changed

- Reworked pull-request CI around measured bottlenecks: stable tests now run concurrently beside
  quality checks, the MSRV compiles test targets without executing the stable suite twice, debug
  path installs reuse the smoke-test build while one unified release check preserves profile
  coverage, and package/install/dependency/chart work is selected from tested path classes. Default-branch registry and sccache warmers feed restore-only PR jobs
  instead of uploading multi-gigabyte PR-scoped target archives, while job summaries report cache,
  network, and target-growth measurements for follow-up tuning.
- The local broker protocol is now `dekopon.dev/broker/v1alpha2`: attestation is one optional
  field on one operation per verb (`capabilities`, `resolveCommand`, `invoke`,
  `recordDeliveredTurn`) instead of eleven shape-specific operations, and a mixed broker/client
  pair now fails at the envelope in both directions. The broker answers an `apiVersion` it does not
  know with `invalid-request` on the first request frame, before anything is authorized, accounted,
  or audited; a client never emits that code, so an older client against a newer broker cannot
  decode the refusal and reports the outcome as unknown rather than as refused. Broker and gateway
  upgrade in lockstep; see `docs/upgrading.md`. (#20)
- The interactive console moved out of this repository to `dekopon-agents/dekopon-console`, taking
  `ratatui`, `crossterm`, five duplicate-version `deny.toml` exemptions, the `dev.<surface>.<name>`
  subject service, and the broker's `allowDevelopmentSubjects` field with it. (#22, #32)
- Route-scoped image generation collapsed to one `imageGenerator:` block with a boolean route
  opt-in; see `docs/upgrading.md`. (#27)
- `brokerLimits` and `hostLimits` default field by field, so naming one field no longer drops the
  defaults of every other field in the block. (#10)
- The `schemars` feature of `dekopon-core`, `dekopon-capability`, and `dekopon-protocol` is opt-in,
  so a default dependency no longer pulls `schemars`, `schemars_derive`, and `syn`. (#24)
- The provider manager's 73 error variants collapsed into ten a caller can branch on, each naming
  the exact check that refused. (#21)
- The abandoned `fs2` dependency is replaced by `std::fs::File` advisory locking on the audit,
  checkpoint, storage-lease, and provider-store paths. (#30)
- The trusted-file predicate — no symlink, regular, owner-owned, single-link, byte-capped — has one
  definition in `dekopon-core`, with its two permission tiers named. (#13)
- Every exporting process installs its subscriber and flushes its exporters through one
  `dekopon-telemetry` builder, and both daemons' exit records carry the same single `error` field. (#29)
- The Slack, Discord, Telegram, and WhatsApp transports share one reconnect delay, one dedup ring,
  one `retry_after` parser, and one message splitter, and WhatsApp reports its service codes as
  `http-<status>` like the others. (#31)
- The broker's web UI classifies accept failures with the same table the control socket uses and
  logs the errno chain instead of a bare event. (#7)
- Model clients no longer follow an ambient `HTTPS_PROXY`/`ALL_PROXY`; every `dekopon-model`
  transport is built from one agent that disables proxies and redirects. (#2)
- The scripting tool's description no longer tells the model that `[[ ]]` and `set -e` are errors,
  and a test pins the refusal list to what the interpreter rejects. (#28)
- Documentation gates run in their own toolchain-free CI lane covering `README.md`, `AGENTS.md`, and
  `crates/*/README.md`, so a documentation-only pull request can no longer skip them. (#9)

### Removed

- Removed the in-tree Echo, JSONPlaceholder, and memory-chat source workspaces and checked
  components after their standalone public v0.1.0 releases. Core tests, release archives, and image
  staging now fetch exact assets from
  [dekopon-provider-echo](https://github.com/dekopon-agents/dekopon-provider-echo),
  [dekopon-provider-jsonplaceholder](https://github.com/dekopon-agents/dekopon-provider-jsonplaceholder),
  and [dekopon-provider-memory-chat](https://github.com/dekopon-agents/dekopon-provider-memory-chat),
  require checksums pinned in `ci/fetch-external-provider-components.sh`, and keep downloaded Wasm
  ignored. Generic in-tree probes retain host, WIT, authority, resource, and redaction coverage.
- Removed the in-tree `skylight-private` source workspace and checked component. Its public
  standalone source is
  [dekopon-agents/dekopon-provider-skylight-private](https://github.com/dekopon-agents/dekopon-provider-skylight-private);
  no provider release is claimed, and it remains absent from default catalogs, images, policies,
  and deployments.
- Removed the shape-specific broker seam. `dekopon-broker-protocol` drops the six
  `RequestEnvelope` constructors `capabilities_for`, `capabilities_for_chat`, `invoke_for`,
  `invoke_for_chat`, `resolve_command_for_chat`, and `record_delivered_turn_for_chat`, and the six
  `BrokerClient` methods `session_surface_for`, `session_surface_for_chat`, `invoke_for`,
  `invoke_for_chat`, `resolve_command_for_chat`, and `record_delivered_turn_for_chat`;
  `dekopon-broker` drops the six `Broker` entry points `capabilities_for`, `capabilities_for_chat`,
  `invoke_for`, `invoke_for_chat`, `resolve_command_for_chat`, and
  `record_delivered_turn_for_chat`; and `dekopon-agent` drops `BrokerLeg::connect_attested` and
  `BrokerLeg::connect_chat`. The three claim types `ChatAttestation`, `ChatSessionClaim`, and
  `SubjectAttestation` are replaced by one `Attestation`, which the surviving calls take as an
  argument where the shape used to pick the method. (#20)
- `dekopon-brokerd`'s public `ProviderManagerError` lost 63 of its 73 variants. The ten that remain
  — `Configuration`, `StateConflicts`, `FileSecurity`, `Registry`, `DigestMismatch`,
  `LockMismatch`, `StoreFull`, `OperationInProgress`, `Host`, and `Io` — each name the check that
  refused, so a caller branches on the ten instead of matching a variant per message. (#21)
- `dekopon-broker` no longer exports `MEMORY_PROVIDER`, `MEMORY_WORD`, `MEMORY_RECENT`, or
  `MEMORY_SEARCH`, and `MEMORY_RECORD` is private. The chat-memory surface is identified by the
  typed `route:` on a constraint set, so there is nothing left for an outside caller to match
  against. (#12)
- `ProviderConflicts` is no longer defined in `dekopon-broker-host` or `dekopon-provider-host`; it
  lives in `dekopon_provider_sdk::host`, and both hosts re-export it at the old paths. It gained a
  public `wording: ConflictWording` field and is not `#[non_exhaustive]`, so a downstream
  struct-literal construction must name the new field. (#14)
- `CapabilityInvoker::invoke_with_secret_use` is gone from `dekopon-shell`.
  `CapabilityInvoker::invoke` takes `(capability, input, secret_use)` itself, so an implementor can
  no longer forward an invocation while silently dropping the secret binding. (#8)
- A batch of unreferenced public items (`script_outcome_label`, `provider_for`, `header_values`,
  testkit `storage_evidence`/`temporary_dir`, the `_assert_private_path` stub), and `truthy`,
  `is_bare_command_substitution`, and `History::from_turns`, which had only test callers and are
  no longer public. (#34)

### Fixed

- `dekopond` reports every problem in a gateway configuration, every unsatisfiable route, and every
  unusable credential in a single startup refusal, and resolves all chat, model, and
  image-generator credentials before any transport authenticates. (#11)
- A chat refusal is audited with its real class (`attestation-denied`, `unmapped-subject`,
  `agent-denied`, `policy-error`) and the policies that determined it, instead of one flattened
  `chat-attestation-denied`, and each chat message evaluates the `agent.prompt` policy once instead
  of twice. (#5)
- An unaudited storage outcome names the class of the failure that caused it (`quota`, `timeout`,
  `corrupt`, `denied`, `io`) in the error chain and in a new `broker_storage_outcome_unaudited`
  log. (#6)
- A model's `apiKeyEnv` naming an unset, blank, or non-UTF-8 variable is a startup refusal naming
  the variable, instead of a tokenless client that answered every message with a 401. (#4)
- A `${drn:…}` secret reference in a script reaches the broker from a `dekopond` chat session
  instead of being refused inside the process that built the proposal. (#8)
- ChatGPT credential discovery ignores an empty `DEKOPON_CHATGPT_AUTH_FILE`/`XDG_CONFIG_HOME`/
  `HOME`/`APPDATA` export and refuses a relative discovered path instead of writing the rotating
  refresh token into the current directory. (#3)
- `.gitignore` ignores `examples/conditional-write/broker-credentials.yaml`, the path the surviving
  walkthrough tells you to paste a live token into. (#1)
- `docs/dekopond.md` cites the chart's real 270 s pod grace, and `docs/catalog.md` agrees with its
  own four-row reserved-fields table. (#33)

## [dekopon-chart-0.5.0] - 2026-09-11

### Removed

- The chart's broker keeps no audit file. The default `broker.config.inline` and
  `values-pr-summarizer-linter.yaml` no longer set `auditPath` or `serverLimits.auditMaxLineBytes`,
  which the broker refuses as unknown fields; an inline or `existingSecret` `broker.yaml` has to
  drop both before it runs an image with that broker. The broker container no longer mounts the
  state claim's `broker/` subdirectory, so it sees the claim only through its own ChatGPT credential
  subdirectory when `broker.chatgpt` is enabled; the init container no longer creates `broker/`,
  refuses a root-level `audit.jsonl`, or reserves `broker` as a ChatGPT `subdir`. The state claim
  stays for the two seed-once ChatGPT credentials. Audit is the broker's `broker.decision` and
  `broker.execution` log records, on the pod's stdout and on the OTLP receiver `telemetry` names.
  An `audit.jsonl` left on an existing claim is inert.
- The chart has no provider-storage namespace key. `providerStorage.existingKeySecret`,
  `existingKeySecretKey`, `keyDir` and `keyFileName` are refused at render, and the key's projected
  Secret, its init copy, its tmpfs and its broker mount are gone. A storage root from an earlier
  release is refused at broker startup; move it aside first, as
  [`docs/upgrading.md`](docs/upgrading.md#provider-storage-starts-empty-0130) describes.

### Changed

- `ci/verify-init-permissions.sh` asserts that neither daemon mounts the claim root, and drops the
  audit-parent tier, the unmigrated-layout refusal, and the reserved-subdirectory render checks with
  the behaviour they covered.

## [dekopon-chart-0.4.0] - 2026-09-10

### Added

- Helm deployment separates gateway UID 65533 from broker UID 65532, using IPC group
  65534 only for its socket. Init copies each daemon's private configuration separately,
  isolates state and temporary mounts, and preserves seed-once model credentials. Existing
  state claims require the offline ownership/layout migration in the chart README.
- The Helm chart refuses to render an inline `broker.yaml` whose `identities` never map
  the broker's own UID: the readiness and liveness probes run `dekopon-brokerd probe` as
  that UID, so omitting it produces a pod that starts and stays unready.
- `broker.chatgpt.*` seeds a ChatGPT subscription credential for the **broker** once, mirroring
  `gateway.chatgpt.*`: `enabled`, `inline`, `existingSecret`, `existingSecretKey`, `fileName`,
  `subdir` (default `broker-chatgpt`), and the deliberate destructive `reseed`. It is the `authFile`
  a `kind: chatgptSubscription` entry in `broker-credentials.yaml` points at. The file lands in its
  own subdirectory of the state claim as `0600` owned by the runtime UID in a `0700` directory the
  broker can write, which is what a rotation's temporary sibling and rename need, and the broker
  reaches it through its own `subPath` mount of that subdirectory, a sibling of the broker state
  mount rather than a child of it — the gateway receives no mount for it, and
  `ci/verify-init-permissions.sh` asserts that against the rendered manifest. The chart refuses to
  render when the two families would share a directory or collide on one projected source path,
  because the refresh token rotates and two holders of one document eventually revoke the family for
  both. Unlike the gateway's block, this one does not require `gateway.enabled`: the consumer is
  `dekopon-brokerd`.

### Changed

- The init container's seed-once logic is one loop over every seed-once file rather than one copy per
  credential family, so the `[ -e ]` guard, the `stat` assertions, and the `0700` writable-directory
  handling have a single definition. Apart from the UID split and mount isolation above, rendered
  output for a release that enables only `gateway.chatgpt.*` is unchanged.
- `values-pr-summarizer-linter.yaml` carries only the `Agent` document its catalog needs; the
  withdrawn `Capability` and `Provider` kinds refuse to load.
- `ci/verify-init-permissions.sh` additionally proves the broker's family across a cold start, a
  simulated rotation, two restart shapes, and the gated re-seed; that re-seeding one family leaves the
  other alone; that the two are separate documents; that the `authFile` satisfies
  `dekopon-brokerd`'s own Tier A and writable-parent checks as UID 65532; and that the rendered
  gateway container mounts neither the broker's credential directory nor the claim as a whole.

## [dekopon-chart-0.3.0] - 2026-08-29

### Added

- The chart can enable the read-only web UI through `broker.httpBind`. It is empty by default, so
  the rendered deployment passes no `--http-bind` argument at all and neither a Service nor an
  Ingress is created for it. (#25)

### Changed

- `appVersion` names `0.12.0`, and the chart authors `brokerLimits.maxReplayIds: 200000` and
  `hostLimits.maxTotalMemoryBytes: 268435456` explicitly. `0.12.0` defaults both blocks field by
  field, so a chart that names one field no longer silently drops the rest. (#10)

## [0.11.1] - 2026-08-23

### Fixed

- Moved the container image's runtime base from `gcr.io/distroless/cc-debian12` (glibc 2.36) to
  `cc-debian13` (glibc 2.41). `dekopon`'s console gained two weak-linked symbols at `GLIBC_2.39`,
  `pidfd_spawnp`/`pidfd_getpid` — Rust's std probes both at runtime and falls back cleanly when
  either is absent, but glibc's dynamic linker refuses to load a binary naming a version node the
  runtime library lacks at all, weak reference or not, so v0.11.0's container-image publish failed
  outright. Pure infrastructure: no crate's source changed.

## [0.11.0] - 2026-08-23

### Added

- Added `dekopon-provider-sdk-testkit`, an in-process fake broker that loads a provider component
  and runs it against a real `StorageHost` over a temporary root, so storage-backed providers can
  be tested end to end. It skips Cedar and the constraint catalog by minting authorization through
  `AuthorizationGate`, and defaults its per-invocation ceilings from the host limits in force
  rather than restating them. Storage grants are minted per invocation from constant scope
  material, so successive calls reach one durable namespace.
- Added `dekopon console`, an interactive terminal view over a running `dekopon-brokerd`. It opens
  an attested session for one external subject through one catalog agent, shows that agent's
  declared capabilities beside the surface policy actually grants it, runs turns, and draws each
  turn's scripts and capability calls with their exact JSON input and result. A bare `dekopon` opens
  it when standard input and output are both terminals; anywhere else a missing subcommand remains
  a usage error exiting `2`.
- Added `dekopon-tui`, the crate behind that console. It observes the agent loop through decorators
  on `dekopon-agent`'s `ScriptRuntime` and `dekopon-shell`'s `CapabilityInvoker` seams, which is the
  only place a tool call's arguments and results exist: conversation history keeps prompts and
  answers, `shell.command` spans keep argument counts, and audit records keep digests. Neither
  decorator can influence a session. Its local dispatch leg is empty by construction, so every
  capability reaches the broker and no Wasmtime enters the operator CLI's dependency tree — checked
  in CI by the same `cargo tree` gate already applied to `dekopon-run` and `dekopond`.
- Added a `dev.<surface>.<name>` subject service and a `dekopon-brokerd` `allowDevelopmentSubjects`
  opt-in that admits it. It is the only subject service no external service authenticated — a name
  a local caller typed on an owner-only socket rather than one Slack or a carrier verified — so it
  is off by default, and a broker whose configuration names development identities without it lists
  every offending mapping and attestor namespace at once and refuses to start. The opt-in is the
  whole enforcement: configuration is immutable for a process, so a broker started without it holds
  no `dev.*` mapping and an attested development subject resolves to nothing through the ordinary
  unmapped-subject refusal. It exists so `dekopon console` need not borrow `tel.15550100000`, which
  would put a value in `identityMappings`, in policy, and in the audit chain that reads like a phone
  number and is not one. The surface segment scopes a grant to `dev.console` without admitting
  `dev.ci`.
- Added `dekopon_model::chatgpt::resolve_auth_path_named` and `DEFAULT_AUTH_FILE_NAME`, so a second
  consumer can resolve a credential under the documented precedence with a different file name.
  `dekopon console` uses it for `chatgpt-auth.console.json` and refuses to start if discovery lands
  on the shared `chatgpt-auth.json` instead, because the refresh token rotates and a shared file
  means whichever process refreshes invalidates the gateway's copy. An explicit `--auth-file`
  accepts that deliberately.
- Added `read` and `getopts` to the sandboxed shell. `read [-r] NAME...` is what makes
  `cmd | while read line; do ...; done` terminate: it consumes one line per call through a cursor
  on the enclosing pipeline stage and reports end of input as a status rather than a diagnostic,
  which would otherwise be one message per loop iteration. Several names split the line on
  whitespace runs with the remainder in the last, a rule local to `read` rather than a return of
  IFS word splitting. `getopts` parses a shell function's own flags with `OPTIND` and `OPTARG`, and
  is scoped to a function because that is the only place positional parameters exist here.
- Made `set -e`, `set -u`, and `set -o pipefail` real in the sandboxed shell, with their `+` forms,
  and added `${PIPESTATUS[@]}`. `set` was refused outright before on the grounds that an option
  changing nothing while looking like it had is the exact silent wrongness this shell refuses;
  that argument stops applying once the option is enforced and still holds for every option that
  is not, so `set -x`, `set -o noclobber`, and `set --` now end the script by name rather than
  being ignored. `errexit` exempts the three positions bash exempts, and they compose. `pipefail`
  matters more here than in bash: `some.capability x | jq .` succeeded by default even when the
  capability never ran, because `jq` was handed nothing and had no complaint.
- Accepted `[[ ... ]]` in the sandboxed shell. It runs the same tests `[` and `test` run — one
  function, so the two spellings cannot disagree — and adds bash's connective grammar (`&&`, `||`,
  `!`, parentheses, short-circuiting) plus the promise that an unquoted expansion is one operand.
  The right operand of `==` is a glob in bash; every pattern here is literal text, so a
  metacharacter there is refused by name rather than compared literally, and `=~` is refused
  outright. Grammar keywords are now mirrored into `dekopon_core::RESERVED_COMMAND_WORDS`, closing
  a hole where a provider could declare a command word like `do` or `then`, load successfully, and
  never be reachable because the parser consumed the word first.
- Made compound commands — `if`, `for`, `while`, `until`, `case`, and the newly accepted `{ ...; }`
  group — usable as pipeline stages, so `cmd | while read-shaped loop` and
  `cmd || { echo failed; exit 1; }` parse, and a compound stage carries its own redirections. A
  piped compound runs in the current scope rather than a subshell, so a `while` loop feeding off a
  pipe keeps the variables it assigns; bash discards them with the subshell, which is the single
  most notorious trap in the language. A stage feeding a pipe or a redirection has its emissions
  collected into one value, the same collection a command substitution already performed.
- Gave the sandboxed shell real parameter expansion: `${NAME:-w}`, `${NAME:=w}`, `${NAME:?w}`,
  `${NAME:+w}` and their colon-free forms, `${#NAME}`, `${NAME[@]}`/`${NAME[*]}`, and the literal
  `${NAME#p}`, `${NAME%p}`, `${NAME/p/r}`. Two answer differently than bash because values are real
  JSON: `${#NAME}` counts elements of an array and keys of an object, and `${NAME[@]}` selects the
  elements of a JSON array rather than emulating a bash array. `${NAME:?w}` ends the script, which
  is what the construct is for. Expansion patterns are literal text like every other pattern here,
  with quoting as the escape hatch while the parser can still see it.
- Gave the sandboxed shell two script-addressable streams. `2>`, `2>>`, `&>`, `&>>`, `2>&1`, `>&2`,
  and `> /dev/null` now redirect a command's diagnostics or its value into a named in-memory
  buffer, and a command may carry more than one redirection. The stdout/stderr split already
  governed behaviour — `$( )` captured the value while diagnostics escaped to the terminal — and
  this makes it something a script can address. `x=$(cmd 2>&1)` therefore captures *why* a
  capability failed rather than only that it did; a quiet command's value, and its type, are left
  untouched. `ScriptOutcome::output` is still the one combined transcript a terminal would show.
- SQL is now available to providers, out of this tree. `turso-sql` is a SQLite-compatible engine
  (`turso_core`, pure Rust) compiled to `wasm32-unknown-unknown`, importing
  `dekopon:storage/durable-files@0.1.0` and nothing else — no WASI, no JS interop, no C in the
  artifact. It lives at
  [dekopon-agents/dekopon-provider-turso-sql](https://github.com/dekopon-agents/dekopon-provider-turso-sql)
  with its own tags and release cadence, because its component is 11 MB and its dependency graph is
  an order of magnitude heavier than any example in this repository. Nothing here depends on it and
  no shipped memory path uses it; an operator who wants it fetches the release asset.

### Changed

- Broker socket discovery now has one definition, `dekopon_broker_protocol::BrokerSocketDiscovery`,
  consumed by `dekopon-run`, `dekopond`, and the console. The precedence and the refusal to probe a
  candidate for existence are unchanged; each caller keeps its own error wording, since "no tier
  applied" is a usage failure to one and a configuration failure to another.
- `dekopon --help` now renders `Usage: dekopon [OPTIONS] [COMMAND]`, because the subcommand is
  genuinely optional on a terminal.
- A whole right-hand side keeps its value rather than collapsing to text for a bare `$NAME` as well
  as a bare `$(cmd)`, so `copy=$obj` followed by `${copy[key]}` works. Previously only the
  substitution spelling survived, and `copy=$obj` silently flattened the object into its JSON text.
- The shell no longer rejects file-descriptor redirection wholesale. Descriptors other than 1 and 2
  (`3>`, `<&`) are still refused by name, as is `2>&1` written *before* the redirection it copies:
  bash duplicates the file description there and leaves stderr on the terminal, this interpreter
  has destinations rather than descriptions, and that spelling is the one a script writes when it
  believes it captured output that went elsewhere.
- Corrected the durable-files documentation: the five-level lock ladder constrains the shape of a
  lock sequence and is consulted by no I/O path, so a guest may read and write at `none` and an
  adapter that never locks is equally correct. The SHM and multiprocess-database disclaimers stand;
  the "no WAL claim" wording did not, since a single-instance WAL engine needs neither and runs on
  these primitives unchanged.
- Rescoped the 2026-08-20 Turso gate result in the roadmap, security model, and experiment log. It
  tested the crates.io `turso` wrapper, whose SDK-kit dependencies are not reachable from the
  engine; it was not a finding about `turso_core`.

### Removed

- The `gh` shell builtin and its six `gh.*` capabilities left this repository. `gh` now ships from
  [dekopon-agents/dekopon-provider-gh](https://github.com/dekopon-agents/dekopon-provider-gh) with
  its own tags, issues, and release cadence — `gh-provider.wasm`, its `.sha256`, and a SLSA
  provenance attestation, the same standard the release archives here are held to.
  `examples/pr-summarizer-linter/`, the only in-tree example carrying a broker configuration, a
  Cedar policy, and a credentials template, moved with it. `examples/conditional-write/` replaces it
  as the walkthrough exercising two authorized calls in one invocation — `http-probe.conditional-write`
  in place of `gh.pull-request.approve`. The container image still ships `gh`, fetched at a pinned
  tag with its digest and build provenance verified before staging.

### Fixed

- Held the `test (Rust 1.89.0)` job to the MSRV it names. `rust-toolchain.toml` pins `channel =
  "stable"`, which outranks the `rustup default` the toolchain action sets, so the job installed
  1.89.0, used it only for a cache key, and then compiled on current stable. It now exports
  `RUSTUP_TOOLCHAIN` and fails loudly if the effective `rustc` or the workspace `rust-version`
  drifts from the pin.

## [dekopon-chart-0.2.1] - 2026-08-23

### Fixed

- The Helm chart's `appVersion` now names `0.11.0`, the current application release, so
  `app.kubernetes.io/version` and a default `image.tag` stop reporting `0.10.0` on pods running a
  later one.
- `charts/dekopon/values-pr-summarizer-linter.yaml` and `charts/dekopon/README.md` now point at
  [dekopon-agents/dekopon-provider-gh](https://github.com/dekopon-agents/dekopon-provider-gh), where
  the pr-summarizer-linter walkthrough moved with the `gh` provider. No rendered manifest changed.

## [0.10.0] - 2026-08-22

### Added

- Added a first text-only Meta WhatsApp Cloud API gateway transport with a signed bounded webhook,
  process-local message-ID deduplication, canonical `whatsapp.<wa_id>` subjects, and pinned Graph
  API text replies.
- Added opt-in route-scoped OpenAI image generation and bounded generated-PNG replies across Slack,
  Discord, Telegram, and the local development transport.
- Added broker-owned, namespace-bound provider storage with strict quotas, transactional JSONL,
  engine-neutral durable files, feature-gated Rust guest bindings, and content-free evidence.
- Added the optional generated `memory-chat` provider and on-demand `memory recent` / `memory
  search` commands, with stable or non-reusing authority-bound continuity across restarts.
- Added chat-scope grants, invocation-bound chat attestations, and dedicated post-transport
  `RecordDeliveredTurnForChat` recording.
- Added opt-in broker-only provider-storage PVC/key mounts and optional container packaging for the
  memory provider.
- Documented the nine refusal, error, and outcome audit events `docs/observability.md` had never
  named, and made an emitted `audit.event` name absent from that file a CI failure.
- Added an optional broker `compileCachePath` for Wasmtime's persistent compilation cache, so a
  restart reads compiled provider code back instead of running Cranelift again.
- Added an optional `dekopon-run --compile-cache <DIRECTORY>` (`DEKOPON_RUN_COMPILE_CACHE`) backed by
  `dekopon-provider-host`'s `HostOptions::compile_cache_dir`, so repeated `inspect`, `invoke`,
  `shell`, and `prompt` processes read Wasmtime's compiled provider code back instead of running
  Cranelift again.
- Added an optional broker `hostLimits.maxTotalMemoryBytes` aggregate guest-memory ceiling, so
  concurrent invocations past the budget are refused instead of being OOM-killed. The broker also
  states the `maxConnections` × `maxMemoryBytes` worst case in one startup line.
- Broker connection, framing, audit-append, and checkpoint failures now log their cause: the
  protocol failure kind, the provider host error, the audit failure category, and the full source
  chain reach `broker_request_frame_invalid`, `broker_audit_append_failed`,
  `broker_checkpoint_poisoned`, `broker_connection_failed`, and `broker_outcome_unaudited`. Wire
  responses are unchanged and stay generic.
- A refused `capabilitiesFor`/`capabilitiesForChat` now emits `broker_capabilities_refused` naming
  the refusal class and the canonical subject on the broker side, while the wire answer stays
  opaque.
- `broker.authorize` now records `policy.errors_present`, and a Cedar evaluation error denies with
  the distinct reason `policy-error` instead of being indistinguishable from `policy-denied`.
  `broker.execute` records `outcome` and the classified `error`.
- `broker.authorize` now records `policy.errors_present`, and a Cedar evaluation error denies with
  the distinct reason `policy-error` instead of being indistinguishable from `policy-denied`.
  `broker.execute` records `outcome` and the classified `error`.
- A finished connection task is now observed as soon as it completes rather than on the next accept,
  so `broker_outcome_unaudited` no longer waits for unrelated traffic on a quiet broker.
- `broker.authorize` no longer stays entered on its worker thread while the authorizing task is
  suspended. The section awaits the replay ledger and, on every denial, a durable audit append that
  fsyncs, so whatever the runtime polled next on that thread was exported as a child of another
  request's authorization while that request's own later events lost it. The span instruments the
  section instead of being held across the awaits; its fields and values are unchanged.

### Changed

- `dekopond` now builds one model client per configured model instead of one per message, so a
  routed message no longer pays a fresh TCP and TLS handshake to the model endpoint before its
  first token. Prompt cache keys and completion options remain per-request.
- `dekopon-protocol` resources now carry a per-resource single-variant `kind`, so a document whose
  `kind` names another resource fails to decode in the crate itself rather than only in
  `dekopon-config`. `model_class`, `policy_profile`, `credential_ref`, `CapabilityStatus`, and
  `ProviderStatus` documentation now matches what 0.9.0 actually does with them.
- `JsonSchema` derives in `dekopon-core`, `dekopon-capability`, and `dekopon-protocol` moved behind
  a default-on `schemars` feature, and `dekopon-provider-sdk` no longer enables it, so a wasm
  provider build drops `schemars`, `schemars_derive`, and `syn`.
- Broker provider components now compile concurrently through Wasmtime's parallel Cranelift backend
  instead of one at a time on a single core, while conflict reporting and the first reported
  failure stay in configured order.
- Broker provider imports are now linked once per component into a cached `InstancePre`, so an
  invocation, description, or command rewrite no longer rebuilds a linker and re-resolves imports.
- The `provider.compile` span now carries the component path, artifact bytes, and elapsed
  milliseconds; each loaded provider emits one info event; `resolve_command` runs inside a
  `provider.resolve_command` span carrying the provider and the command word.
- Added Slack Agent owned-thread continuation: after one explicitly addressed message is freshly
  authorized, that authenticated sender can continue in the exact thread without another mention.
- Added the request-scoped `decline_chat_reply` model tool for unaddressed owned-thread follow-ups,
  allowing the agent to post nothing instead of always taking the last word.
- Added `docs/catalog.md`, the field-by-field `v1alpha1` resource reference, naming what consumes
  each `AgentSpec`/`CapabilitySpec`/`ProviderSpec` field and stating that `policyProfile`,
  `credentialRef`, `status`, and `labels` are read by nothing.
- Added `docs/upgrading.md`, covering the 0.3.0 `rules` → `policiesPath`/`constraintSets` migration,
  the 0.5.0 broker-protocol lockstep, later operator-visible changes, and the restart order.
- Added `docs/operations.md`, an operator index into the per-crate operational contracts, so audit
  checkpoint recovery is reachable from `docs/` instead of only from a crate README.
- An exhausted replay ledger or audit log now answers the new stable failure code
  `capacity-exhausted` and logs `broker_capacity_exhausted`, instead of the retriable
  `broker-unavailable`. Neither bound evicts, rotates, or clears on restart, so a client was being
  invited to retry forever. `maxReplayIds` must be sized against `auditMaxRecords`, which is now
  documented in `docs/broker-http.md` and the chart README.
- A broker socket cleanup failure at shutdown no longer masks the serve or web UI failure that ended
  service; it is logged as `broker_socket_cleanup_failed` and returned only when nothing more
  significant failed.
- The `--http-bind` web UI now serves at most sixteen concurrent connections, refusing rather than
  queuing further ones, and drops any connection that exceeds a thirty-second budget from accept to
  close; both ceilings are configurable through `dekopon_webui::serve_with_limits`.
- The web UI emits one `debug` tracing event per request with method, path, status, and response
  bytes, and no query string or body.
- Web UI provider pages are rendered once at broker startup instead of per request, the dashboard's
  agent inventory is shared by reference rather than deep-copied per render, and the provider page's
  "Manifest API" row now shows the manifest's own `apiVersion` value instead of the Rust variant
  name.
- The web UI's "Fuel yield interval" row now reports the interval `dekopon-broker-host` actually
  configures rather than re-deriving it.
- A route that names an image generator on the text-only WhatsApp transport is now a startup
  failure, rather than paying a model for a PNG that has no delivery path.
- A WhatsApp answer longer than one 4,096-scalar text message is now split at a line boundary and
  sent as consecutive messages instead of truncated, matching the Discord transport; a failure after
  the first chunk reports `partial-delivery` and records no delivered turn.
- A transport endpoint override must now be a literal loopback address (`127.0.0.1`, `::1`); the
  name `localhost` is no longer accepted, because what it resolves to is the resolver's decision.
- Chat replies now produce opaque receipts only after complete service/kernel transport acceptance;
  durable recording uses the exact bounded answer once and is never retried automatically.
- Storage-backed audit and telemetry omit raw identity/scope/provider fields and exact payload byte
  totals, using domain-separated keyed commitments and coarse counters instead.
- Storage now uses retained descriptor-relative tree operations, base→generation lease ordering,
  exact manifest/entry reservations, bounded finalization, strict recovery/quarantine, and
  canonical effective-authority generations independent of configuration ordering.
- Chat recording now uses service-typed scope-bound delivery identities and requires successful
  Slack/Telegram HTTP status; legacy subject-only attestors retain ordinary non-memory chat access.
- Memory composition now validates complete compaction/read/write/host-call/file/input/result/Wasm
  memory and fuel headroom, so every accepted default store can advance and query at its bounds.
- Catalog validation now scans the whole file and reports every duplicate, invalid name,
  unsupported API version, and missing reference in one list, instead of stopping at the first.
- `agent.spec.providers` is now held to the providers the agent's own capabilities route to, in
  both directions, so a rendered provider inventory can no longer drift from the capability list.
- The HTTP grant entry grammar — exact authorities, exact method tokens, and the entry-count cap —
  now lives once on `HttpConstraints::validate` and is enforced by `AuthorizationGate`,
  `dekopon-broker`, and `dekopon-http-host` alike. The broker's accepted set is unchanged; the gate
  and HTTP host no longer accept entries the broker refuses.
- The capability-shaped command-word refusal now explains the real mechanism: the shell resolves
  provider command words before capability fallback, so such a word would shadow the capability of
  that name.

### Removed

- Removed `dekopon-testkit`, which no workspace crate depended on, the `dekopon-capability`
  dependency of `dekopon`, `thiserror` from `dekopon-provider-sdk`, four unreferenced dependencies
  of `dekopon-run`, and three of `dekopon-telemetry`.
- Removed `CapabilityDescriptor` and `ProposedInvocation`'s unused `Deserialize` derive from
  `dekopon-capability`, `ResourceReader` from `dekopon`, and the single-implementation `Provider`
  trait from `dekopon-provider-host`, whose methods are now inherent on `WasmProvider`.
- A Cedar literal outside the Dekopon identifier grammar now returns `UnknownAction` or
  `UnknownProvider` in tolerant startup mode instead of an opaque validation error, and a policy
  that cannot be canonicalized for the policy digest refuses startup instead of silently degrading
  to source text.

### Fixed

- Bounded every Slack Socket Mode read, and opening a socket, with a 90-second liveness deadline,
  so a half-open connection is abandoned and reconnected instead of wedging every Slack route
  silently and indefinitely.
- Bounded `dekopond`'s exit after the shutdown grace expires, so abandoned blocking session work can
  no longer overshoot the pod's termination grace by a further full model timeout.
- `dekopond` now exits non-zero when every chat transport has ended without a requested shutdown,
  and re-announces individually dead transports as `gateway_transports_degraded` on an interval
  instead of logging them once.
- Telegram answers longer than 4,096 UTF-16 characters are now split losslessly across sequential
  messages instead of being rejected whole, which left the sender with no reply at all.
- Discord no longer holds its REST lock across a rate-limit wait, so one throttled reply stops
  delaying other sessions' answers and mid-session attachment refreshes.
- Gateway broker report failures now log a stable `category`, with `timeout` distinguished from a
  client failure, on both `gateway_agent_inventory_report_failed` and `gateway_usage_report_failed`.
- Serialized ChatGPT subscription refreshes across processes on an advisory lock beside the
  credential file, adopting a record another process rotated instead of presenting a refresh token
  the provider has already invalidated, and kept a turn alive on the freshly rotated in-memory
  credential when persisting it fails.
- Reported the endpoint's own error body on a failed chat completion, device authorization, or token
  request instead of a bare `http status: <code>`, including the OAuth `error` code that
  distinguishes an expired credential from a transient rejection.
- Kept a device login polling through a transient network failure until its fifteen-minute deadline
  rather than discarding the user code on one dropped packet.
- A transient `accept` failure on the broker's Unix listener — `EMFILE`, `ENFILE`, `ENOBUFS`,
  `ENOMEM`, `ECONNABORTED`, `ECONNRESET`, or `EINTR` — no longer exits the privileged daemon. It is
  logged as `broker_accept_retried` with its errno and retried after a bounded backoff; every other
  accept failure stays fatal.
- Broker shutdown now drains the Unix listener, the provider-storage GC, and the web UI concurrently
  against one shared deadline. They previously ran in sequence, each under its own full
  `shutdownGraceMs`, so a process with `--http-bind` could take two or three graces to exit against a
  `terminationGracePeriodSeconds` that budgets one.
- Startup frame validation now also bounds the capability response an attested session receives, not
  only each direct peer's. In a gateway deployment the peer holds almost nothing while the mapped
  principals hold the real capability sets, so an oversized response passed startup and then failed
  `write_frame` on every session open — the exact failure the check exists to prevent.
- A finished connection task is now observed as soon as it completes rather than on the next accept,
  so `broker_outcome_unaudited` no longer waits for unrelated traffic on a quiet broker.
- `--secret-name` is now validated per DNS-1123 label, so names such as `a.-b.c` are refused before
  the credential is printed rather than by `kubectl apply` afterwards.
- Configuration discovery no longer treats an unexaminable default candidate as absent; anything
  other than "not found" fails and names the candidate instead of loading a lower-precedence file.
- A single provider declaring one command word twice is now reported as exactly that, rather than
  as a collision between more than one provider.
- Telegram subjects are now required to be numeric in both the constructor and the parser, so an
  `identityMappings` typo such as `telegram.alice` is refused at broker startup instead of being
  accepted as an unmatchable subject.
- The Agent Slack manifest now requests public/private channel history events required to observe
  continuations; ambient traffic is discarded inside the transport before routing or inference.
- Storage reservations now size the candidate manifest with a fixed-width commitment placeholder
  instead of recomputing a content HMAC over every dirty file on every positional write, so
  appending frames costs bytes hashed linear in the change set rather than quadratic in file size.
  Reservations are byte-identical and durable manifests still carry real commitments over real
  bytes.
- `dekopon-run invoke --repeat N` emits one lifecycle log record for the first iteration plus one
  summary rather than one per iteration; failures still report individually and the JSON report is
  unchanged.
- OTLP over HTTP builds one blocking HTTP client per process instead of one per signal.
- OTLP export failures now report themselves. The OpenTelemetry `internal-logs` feature is enabled,
  so a rejected token, a missing `organization` header, or an unreachable receiver reaches the
  runner's stderr and the daemons' stdout instead of being discarded in silence; every binary keeps
  the `opentelemetry` target off its own OTLP layers so a failure can never be re-exported.
- `grpc` transport reaches an `https://` endpoint. The OTLP exporter now enables WebPKI roots for
  tonic, matching the workspace's TLS stance and the documented promise that both transports are
  first-class.
- The `service.version` resource attribute now carries the exporting executable's own version
  rather than `dekopon-telemetry`'s.
- `--otel-telemetry-payloads` is honored with no OTLP endpoint configured, so the flag can no
  longer be silently ignored; a `--trace` file is a sink like any other and follows the opt-in.
- `dekopon-run --max-frame-bytes` and `--io-timeout-ms` are now refused without `--broker`, like
  every other broker connection flag, instead of parsing and configuring nothing.
- The runner's broker-leg connect record carries `audit.event = "broker.leg.connected"`, the
  resolved socket tier, and the session trace, so it is queryable like every sibling audit event.
- Payload telemetry now emits `agent.model.prompt` whole on a session's first model turn and only
  the messages appended since the previous turn thereafter, ending the quadratic re-ship of one
  conversation's transcript.
- A textual chat asset is clamped to 256 KiB on the way into the prompt with a trailer naming the
  cut, instead of reaching the model whole and ending the session with a context-length rejection.
- A repeated `inspect_agent_config` call is answered with a short pointer at the copy already in
  the conversation rather than a second full serialization retained for the rest of the session.
- `IdSequence::new` now rejects a prefix whose derived invocation identifiers would exceed the
  identifier length bound, instead of constructing a session whose every capability call fails.
- A broker capability snapshot naming the same capability twice is refused, listing every repeat,
  rather than silently last-winning into disagreeing `cap --list` and `inspect_agent_config` views.
- Removed a run of spaces from the model-facing scripting tool description.
- Direct `dekopon-run` provider loads now report every duplicate provider, duplicate capability, and
  command-word conflict in one failure instead of stopping at the first, and refuse the same
  command-word conflicts `dekopon-brokerd` refuses at startup.
- Immediate-mode `provider.invoke` spans now carry input/output byte counts and remaining fuel, and
  a deadline, output-ceiling, or component failure emits a `WARN` naming the wall it hit.
- One long-lived deadline worker per runtime now arms each direct provider call instead of a thread
  spawned and joined per describe and invoke.
- A direct provider call that completes at its deadline boundary now returns its output; only a
  failed call is reported as a timeout, and it keeps the Wasmtime error as the timeout's source.
- A broker provider artifact is now read once and its recorded SHA-256 is of the exact buffer
  Cranelift compiled, replacing a before/after comparison that a change-and-revert could pass. The
  unreachable `ArtifactChanged`, `DuplicateProvider`, and `DuplicateCapability` broker-host error
  variants are gone.
- A provider exporting `resolve-command` with the wrong signature is now reported as a type
  mismatch instead of as an absent export, and the export is proven from the component's own type
  rather than by instantiating it once at startup.
- A provider exporting `resolve-command` with the wrong signature is now reported as a type
  mismatch instead of as an absent export, and the export is proven from the component's own type
  rather than by instantiating it once at startup.
- A provider whose manifest cannot be serialized now describes itself with the serialization error
  instead of an empty description a host misdiagnoses.
- `HttpError` renders the `dekopon:http@1.0.0` kebab-case error names instead of Rust variant
  spelling.
- A Cedar literal outside the Dekopon identifier grammar now returns `UnknownAction` or
  `UnknownProvider` in tolerant startup mode instead of an opaque validation error, and a policy
  that cannot be canonicalized for the policy digest refuses startup instead of silently degrading
  to source text.
- An abandoned `jq` filter is now logged with its elapsed time and counted; `jq` refuses to start a
  new filter once too many non-terminating workers are still running in the process, and
  `dekopon_shell::abandoned_filter_workers` reports the live count.
- Script output no longer loses an oversized line entirely: a line too large for the retained tail
  is kept as a clamped prefix, so a script's large final result survives truncation.
- A `grep` or `sed` pattern ending in an escaped `\$` now matches a literal dollar sign instead of
  being read as an end anchor plus a stray backslash.
- A command substitution now honors a suppressed trailing newline, so `v=$(printf '%s' a; printf
  '%s' b)` is `ab` rather than `a\nb`.
- A command that produces no value no longer contributes a blank line to a command substitution, so
  `$(true; echo a)` and `$(echo a; true)` are both `a` rather than gaining a leading or trailing
  newline.
- A capabilities answer now costs one Cedar pass instead of two. The capability listing and the
  command words are derived from a single authorized constraint-set filter, `capability_view`, used
  by the readiness probe's `capabilities`, `capabilitiesFor`, `capabilitiesForChat`, and the startup
  frame check. Both halves still come from the one evaluation an invocation would receive, so a
  listing can no more disagree with a decision than before.
- The durable audit log no longer retains every record hash and a second copy of every restored
  invocation identifier for the life of the process — roughly 30 MB at the production caps, for
  state read only at startup. It keeps the one-record reconcile window `contains_checkpoint`
  actually needs, and `FileAuditLog::replay_ids` becomes the consuming `take_replay_ids`, because
  the broker's own replay ledger owns those identifiers from then on. Records on disk are
  byte-identical, and an audit file written by an earlier build still verifies.
- Hot-path allocations are gone from the paths every chat message crosses: an audit event is
  serialized once for both its hash material and its durable line, evidence digests stream into the
  hasher instead of copying an entire provider response to prefix a label, `ExternalSubject`
  namespace checks and identity resolution compare segments instead of building a canonical string,
  identifier deserialization reuses its buffer, and `dekopon-policy` parses its constant Cedar
  entity type names once at construction rather than three times per authorization.
- `ClientError::Protocol` now carries the exchange phase and renders its bounded framing detail, and
  `ClientError::may_have_executed` covers both a lost response and `outcome-unaudited`. A script
  reaching that state receives `denied` (exit `126`) instead of a retryable failure. Invalid frame
  bounds now surface as the separate `ClientError::Limits`, and `capabilities_for` is removed in
  favor of `session_surface_for`.
- Frame payloads are now read incrementally, so a peer-claimed in-bound length no longer allocates
  before any payload byte arrives, and one frame is written with one `write_all` instead of two.
- `AgentInventory::validate` and `ModelUsageReport::validate` name the offending agent and the exact
  bound; `dekopon-brokerd` logs that reason server-side while the wire message stays generic.
- Native HTTP telemetry now records the failure class and its static sanitized message, emits the
  `accounting.http.request` record for every attempt including one refused before a destination was
  resolved, omits status rather than reporting `0` when no response arrived, and publishes accounted
  bytes under `dekopon.http.*.accounted_bytes` instead of the OTel payload-size names.
- Broker-mediated HTTP now reuses one resolution and one pinned client per execution context while
  the `(host, addresses)` pin set is unchanged, so a multi-call capability shares a warm connection
  instead of paying a fresh lookup and TLS handshake per request.
- Destinations resolving to more addresses than the native pin set holds are now deduplicated and
  truncated, with every retained address still validated, instead of failing the whole request.
- Fixed `http.request` spans mis-parenting concurrent trace events: the span is now attached with
  `Instrument` rather than an entered guard held across DNS, connection, and body awaits.
- Fixed IPv6 literal destinations, which could never match a grant or be resolved because the URL
  host was carried bracketed into the canonical authority and the resolver lookup.
- Native HTTP client-builder failures are now reported as `internal` rather than as a wire-level
  protocol failure.
- HTTP call evidence now records a status-less entry for a request the credential binding refuses,
  so evidence counts reconcile with the request budget the attempt consumed.
- `docs/broker-http.md` now documents the `provider-error` failure code, the deliberately ungated
  `resolveCommand` operation, and a version-and-compatibility section stating that all four
  executables upgrade together; its startup-validation section no longer claims every entity literal
  is proved, since agent names are the deliberate exception.
- `docs/run.md` no longer describes the gateway chat client as stateless: `--subject` plus
  `--conversation` selects a persistent history on a `persistent` route, including one a chat-service
  sender created.
- Corrected the `dekopon-model` attachment-rendering example, added `resolveCommand` to the
  `dekopon-broker-protocol` README, fixed the `dekopon-provider-sdk` WIT-package description and
  documented `export_provider_with_commands!`, dropped the stale `0.1.x` and `0.1.0` version pins
  from `docs/cli.md` and `dekopon-capability`, and gave `Broker::capabilities` its own rustdoc.
- A chat-service reply that is not valid JSON is now reported as `malformed-response` carrying the
  parse position, distinct from the well-formed-but-missing-field `response` class it previously
  shared, so an interposed proxy's HTML error page and a renamed API field no longer look alike.
- A broker `policy-denied` the policy engine never evaluated — a request the Cedar schema does not
  admit — now emits `policy.request.refused` naming the reason. The wire result and audit reason
  stay `policy-denied`, so the taxonomy callers act on is unchanged.
- A retained storage document that fails to decode now emits `storage_document_decode_failed` with
  the decode class, line, and column, and nothing else; a corruption error previously named a scope
  and left no description of what was actually wrong with the retained state.
- Broker daemon configuration failures now name what refused them: an invalid storage path, storage
  limit, or frame limit reports the offending field and its underlying cause rather than collapsing
  into one shared "invalid limits" message.
- Native HTTP malformed-URI failures now carry the parser's reason, and a failed DNS lookup is
  traced inside the `http.request` span rather than being reduced to `outcome=failed`.
- `runner.command` no longer holds a `tracing` span guard across suspension points, so a concurrent
  task's events could parent under the wrong span and the holder's own events lost their parent on
  resume. The span instruments the section instead, matching `http.request` and `broker.authorize`.
- The workspace now denies `await_holding_invalid_type` for `tracing`'s `Entered` and `EnteredSpan`,
  so a span guard held across an `.await` is a compile error rather than a review catch.

### Security

- Swept abandoned `chatgpt-auth.tmp-*` staging files, which hold access and refresh tokens in the
  clear, on every credential save and on `dekopon auth chatgpt logout`, and `fsync`ed the credential
  directory after the rename so a rotated credential cannot be lost to a power failure.
- Direct `dekopon-run` provider stores now bound table elements, tables, linear memories, and core
  instances as well as linear-memory size, closing a `table.grow` path that could allocate far past
  `--max-memory-bytes`.
- Script traces now open one `shell.script` span per run carrying the whole run's command totals,
  and emit only the first 256 `shell.command` spans at `INFO` so a loop-heavy script cannot export
  one span per step.
- A piped value now moves from one pipeline stage to the next and is shared with a function body's
  statements rather than deep-copied for each of them, and `grep` no longer copies every input line
  it tests.
- Command-word and namespace resolution now ask `CapabilityInvoker` membership questions
  (`has_command_word`, `grants_namespace`) instead of materializing, sorting, and deduplicating both
  session legs' capability and command-word lists for every command a script runs. Resolution order
  is unchanged.
- `jq` reuses one filter worker per thread instead of spawning and joining a thread per call, and
  values cross that boundary directly rather than through JSON text on each side. A filter output
  JSON cannot represent — `nan`, `infinite`, a byte string, a non-string object key, or nesting
  past 128 containers — is still refused, now by name rather than as a parse error, and a float no
  longer loses its last bit to the round trip.
- WhatsApp webhook HMAC is checked over exact raw bytes before parsing; WABA/phone scope and sender
  come only from the signed envelope, transport secrets remain gateway-only, and outcome-unknown
  Graph sends are never blindly retried.
- Every refused WhatsApp webhook request now names its reason in telemetry, rate-limited to one
  content-free line per reason per minute carrying the count it stands for, so a wrong app secret is
  visible without letting an unauthenticated caller drive log volume.
- A transport credential environment variable that is exported but blank is now a startup failure
  naming the variable: an empty HMAC key verifies signatures anyone can compute, and an empty bearer
  token is still sent as a header.
- A failed WhatsApp `accept()` is now classified instead of ending the listener: a dead connection is
  ignored and descriptor or buffer exhaustion is retried after a short pause, so one transient
  failure can no longer silently take the only inbound transport off the air for the process's life.
- Generated images use one fixed public model endpoint, one attempt and one 8 MiB PNG per session,
  gateway-owned filenames and authenticated reply targets, and never enter prompts, conversation
  memory, durable chat records, telemetry payloads, provider components, or broker protocol.
- Direct `dekopon-run`, legacy broker operations, and generic chat invocation cannot discover or
  execute hidden memory recording. Storage imports receive only an exact interface/access grant.
- Documented finite JSONL dedup capacity, no automatic replay/deletion/export, no encryption-at-rest
  claim, native-I/O timeout and same-UID filesystem limitations, and no database/WAL/SHM claim.
- Every web UI response now carries the closed no-store/nosniff/no-referrer/CSP header set,
  including the 405 axum produces for a mutating method, which previously left the router unprotected.
- Bound Slack continuation ownership to an exact transport-authenticated workspace/channel/thread/
  sender tuple, claimed only after fresh authorization, revoked on refusal, capped in memory, and
  cleared on restart. A decline selected alongside work runs nothing, and capability work requires
  a visible reply—or a fixed audit-before-retry warning when the turn budget is exhausted—rather
  than permitting the model to hide an effect.

## [dekopon-chart-0.2.0] - 2026-08-22

### Added

- Added an opt-in chart-managed ClusterIP Service and readiness-gated gateway port for an
  operator-owned exact-path webhook ingress.

### Changed

- The Helm chart's `terminationGracePeriodSeconds` now covers both drains in sequence — the
  gateway's and then the broker's `shutdownGraceMs` plus `drainBudget.bufferSeconds`, 270 s at the
  shipped defaults — and `helm template` refuses a shorter budget instead of letting the kubelet
  SIGKILL a draining broker mid-invocation and mid-audit-append.

### Fixed

- The Helm chart's `appVersion` now names the current application release, so
  `app.kubernetes.io/version` and a default `image.tag` stop reporting `0.4.0` on pods running a
  later one.
- `charts/dekopon/README.md` separates "never installed on a cluster" from "not published"; chart
  `0.1.0` and the container image it pulls are both published.
- Retained Helm chart claims now also carry `argocd.argoproj.io/sync-options:
  Prune=false,Delete=false`, so a GitOps prune cannot delete the audit chain, its checkpoint, the
  live ChatGPT credential, or durable provider data that only a Helm-uninstall annotation protected.

## [0.9.0] - 2026-08-20

### Added

- Added the opt-in Exploration-only `skylight-private` broker provider proof of concept with two
  unofficial, private, unsupported, mock-only account/frame reads. It is absent from default
  catalogs, images, policies, and deployments (#120).
- Added opt-in native in-flight activity for Slack, Discord, and Telegram chat sessions: Slack Agent
  `processing`/Stop lifecycle with classic/free `:tangerine:` reaction fallback, Discord typing,
  Telegram topic-aware chat actions, separate classic/Agent Slack manifests, and Slack's required
  Agent View App Home event subscription (#122, #124).

### Changed

- Application release tags now publish all crates.io packages automatically through trusted
  publishing; manual workflow dispatch remains an idempotent recovery path (#121).

### Security

- Bound each Skylight read to one fixed HTTPS GET and a static short-lived destination-bound broker
  bearer, while keeping authorization and OAuth out of the guest and projecting only bounded IDs
  and optional frame names. The pinned pyskylight MIT notice is adjacent to source and artifact
  (#120).
- Derive activity and Stop targets only from authenticated chat envelopes, start activity only after
  fresh broker authorization, prevent model-controlled status content, and cooperatively suppress
  later model/tool work, stale answers, and history commits after a Slack Agent Stop event (#122).

## [0.8.1] - 2026-08-20

### Fixed

- Raised the per-model-turn tool-call ceiling from four to ten so bounded multi-attachment requests
  reach the attachment-specific limit instead of failing the entire session as runaway fan-out
  (#118).

## [0.8.0] - 2026-08-20

### Added

- Added Discord Gateway v10 transport support for direct messages, explicit guild mentions,
  resumable sessions, no-ping replies, and bounded lazy photo/file attachments with signed-URL
  refresh (#114).

### Changed

- Backfilled release history and made pull-request and tag validation require a dated, non-empty
  changelog entry for future application and Helm chart releases (#113).

### Security

- Discord uses only non-privileged message intents, derives `discord.<user id>` from authenticated
  Gateway payloads, sends bot credentials only to pinned Discord REST/Gateway origins, and sends no
  token to host-validated CDN downloads. Model-authored replies cannot trigger Discord mentions.

## [0.7.0] - 2026-08-19

### Added

- Added authorized `inspect_agent_config` gateway introspection, exposing a bounded view of the
  agent's exact standing instructions, model class, session limits, conversation settings, and the
  sender's freshly authorized capability metadata (#109).
- Added typed, opt-in agent-configuration views to `dekopon-agent` and an
  `agent.config.inspected` telemetry event; `dekopon-run prompt` does not enable this tool.

### Changed

- Clarified Slack onboarding for the separate `xapp-…` Socket Mode and `xoxb-…` bot tokens,
  including scopes, environment variables, revocation, and reinstall behavior (#108).

### Fixed

- Made agent configuration inspection repeatable under the prompt loop's shared per-turn tool-call
  and model-step limits (#110).

### Security

- Configuration inspection reuses the sender's fresh effective capability snapshot, grants no
  authority, and omits policy source, constraints, identities, endpoints, denied or merely declared
  capabilities, and credential references or values.
- Required an empty argument object and limited each result to 128 KiB. Inspection consumes no
  capability budget, makes no broker invocation, and creates no durable broker audit record.
- Authorized users can retrieve standing instructions verbatim; operators must not place secrets
  in system prompts.

## [0.6.0] - 2026-08-19

### Added

- Added the opt-in `dekopon-webui` dashboard to `dekopon-brokerd`, showing provider metadata,
  bounded runtime metrics, gateway-reported agent inventory, and model-token totals (#103).
- Added bounded, best-effort gateway status reporting over the local broker protocol. Reports are
  process-local and informational, not authorization, audit, or billing records.

### Changed

- Replaced the approval-oriented rubber-stamper example with a comment-only PR summarizer/linter
  using existing narrow GitHub capabilities and a head-pinned review (#105).
- Centralized and validated the crates.io publication order while reducing duplicated release
  builds and improving recovery caches (#104).

### Fixed

- Forwarded `expectedHeadSha` for comment and request-changes reviews as well as approvals (#105).

### Security

- The dashboard opens no port unless `--http-bind` is supplied. It is deliberately unauthenticated
  and read-only, so the selected bind address and surrounding network are its access boundary;
  displayed gateway reports never influence policy or execution.
- Rejected userinfo in OTLP endpoint URLs and failed broker startup if a provider artifact changed
  while being compiled.

## [0.5.0] - 2026-08-19

### Added

- Added bounded, on-demand Slack and Telegram attachment access, stable per-conversation asset
  references, and multimodal image/file model messages (#94–#98).
- Added provider-declared shell command words and the optional `provider-commands@0.2.0` resolver
  surface; no bundled provider declared a new command word in this release (#89–#90).
- Added deterministic, non-recursive provider-directory loading for `dekopon-brokerd` and
  `dekopon-run`, with ownership, mode, and provider-count checks (#85).

### Changed

- Made broker startup tolerant of policy references to unloaded providers by default, with
  structured warnings and a `strict: true` compatibility mode; unrouted or unconstrained
  invocations remain denied (#84).
- Changed the alpha broker protocol for policy-filtered command words and command resolution,
  requiring lockstep deployment of broker and clients (#90).
- Rewired release automation to invoke container and Homebrew delivery directly after GitHub
  release creation instead of relying on an event that `GITHUB_TOKEN` could not trigger (#82).
- Reported guessed commands in an authorized namespace as `not-granted` while withholding the
  guessed word unless payload telemetry is enabled (#86).

### Fixed

- Restored Slack and Telegram upload routing, captions, attachment continuity after follow-up turns
  and history trimming, and CommonMark rendering in Slack responses (#81, #83, #96–#98).

### Security

- Constrained attachment reads by media type, size, attempt count, inventory size, and validated
  Slack redirect hosts; retained state and default telemetry contain references and metadata rather
  than attachment bytes.
- Updated `h2` to address RUSTSEC-2026-0258 denial-of-service risks from empty DATA frames (#92).

## [dekopon-chart-0.1.0] - 2026-08-18

### Added

- Released the initial independent Helm chart for application 0.4.0. The default render creates
  configuration, retained state, and a singleton broker deployment with deny-by-default sample
  policy (#71).
- Added an optional co-located `dekopond` gateway, broker-socket startup gating, inline or
  existing-object configuration sources, and seed-once persistent ChatGPT credentials with
  explicit destructive reseeding.

### Changed

- Enforced one replica with `Recreate`, a retained RWO state claim, and real broker-socket startup
  and readiness probes; the chart creates no Service or Ingress.
- Published the chart independently as
  `oci://ghcr.io/dekopon-agents/charts/dekopon:0.1.0`.

### Security

- Defined the pod and UID/GID 65532 as one deliberate trust domain. Daemons run non-root with
  read-only roots, dropped capabilities, RuntimeDefault seccomp, and no service-account token.
- Used a narrowly privileged root init container to copy projected secrets into owner-only regular
  files. Inline credentials remain visible in Helm release values, so existing Secrets are
  preferred; the init requirement targets Pod Security `baseline`, not `restricted`.

## [0.4.0] - 2026-08-18

### Added

- Added `dekopon auth chatgpt export` for rendering an existing local ChatGPT login as canonical JSON
  or a Kubernetes Secret (#72).
- Added the first multi-architecture container image for Linux AMD64/ARM64 and Homebrew installation
  for all four Dekopon executables (#70, #75).
- Added an operational 1Password/External Secrets guide without claiming a built-in
  `ExternalSecret` or secret-store integration (#73).

### Changed

- Reduced release archives to macOS ARM64 and Linux ARM64/x86-64, retiring Intel macOS artifacts
  (#74).
- Kept application authority and process boundaries otherwise unchanged from 0.3.0; the Helm chart
  is documented in its separate `dekopon-chart-0.1.0` entry.

### Security

- Made credential export an explicit cleartext escape hatch requiring `--expose-credential`,
  rejecting quiet mode and terminal output without another acknowledgement, and performing no
  network request. Exported credentials are rotation-sensitive seeds, not backups.

## [0.3.0] - 2026-08-17

### Added

- Added the unprivileged `dekopond` gateway with bounded Slack Socket Mode, Telegram long polling,
  and owner-only local development transports (#55).
- Added opt-in in-memory persistent conversations, opaque prompt-cache routing, and
  `dekopon-run chat`; one-shot routing remains the default (#58–#63).
- Added shared bounded prompt/session handling in `dekopon-agent`, including catalog standing
  instructions.
- Added a broker-only GitHub provider and constrained `gh` shell surface for 19 separately
  authorized read and write capabilities, without an API or GraphQL passthrough.

### Changed

- Replaced exact-match broker rules with bounded Cedar authorization. This is a breaking
  configuration migration from `rules` to `policiesPath` and `constraintSets` despite retaining the
  `v1alpha1` API version.
- Expanded release packaging and privilege-boundary checks to all four executables and 20 public
  crates, and raised the Rust MSRV to 1.89.0 (#69).

### Fixed

- Corrected Slack thread identity, strict direct-message decoding, bounded conversation-history
  construction, and packaging of `dekopond` and provider examples (#57–#59, #67, #69).

### Security

- Added broker-held destination-bound bearer credentials, canonical external subjects,
  owner-controlled mappings, attestor namespaces, and a separate `agent.prompt` authorization
  gate. Persistent conversations cache text, not authorization; each message obtains fresh broker
  authority.

## [0.2.0] - 2026-08-16

_This is the first application tag represented in repository history. The last 0.1-versioned
snapshot is only a comparison marker; no authenticated `v0.1.0` tag exists._

### Added

- Added the Unix-only privileged broker daemon and unprivileged runner clients with peer-UID
  authentication, bounded framing and concurrency, deny-by-default authorization, replay-resistant
  invocations, and graceful draining (#20–#27).
- Added policy-constrained native HTTP provider execution and a JSONPlaceholder demonstration with
  separately authorized read and external-write capabilities (#20–#26).
- Added the bounded `dekopon-shell` interpreter and a model prompt mode exposing one bash-style
  scripting tool with direct-first, broker-fallback capability dispatch (#34–#35).
- Added correlated runner/broker OTLP tracing, structured broker logs, sanitized accounting events,
  and an OpenObserve smoke-test deployment (#36, #47–#54).

### Changed

- Configured tag releases to validate the workspace and assemble provenance-attested Linux and
  macOS archives containing the three executables and provider fixtures.

### Fixed

- Preserved sanitized HTTP evidence when an external effect succeeded before guest failure,
  rejected disguised plaintext bearer-token hosts, and distinguished broker-unavailable from
  potentially effected but unaudited outcomes (#29–#31).
- Hardened shell parsing, resource bounds, environment isolation, deadlines, and telemetry exporter
  validation.

### Security

- Kept direct execution structurally separate from privileged broker and native-HTTP crates, and
  enforced destination, method, TLS, DNS, header, redirect, and resource constraints in the broker
  HTTP path.
- Added owner-only hash-linked audit records with checkpoint recovery and payload-redacted
  telemetry, and updated Wasmtime to 36.0.13 for RUSTSEC-2026-0222 (#23, #27, #32).

[Unreleased]: https://github.com/dekopon-agents/dekopon/compare/v0.15.2...HEAD
[0.15.2]: https://github.com/dekopon-agents/dekopon/compare/v0.15.1...v0.15.2
[dekopon-chart-0.8.2]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.8.1...dekopon-chart-0.8.2
[0.15.1]: https://github.com/dekopon-agents/dekopon/compare/v0.15.0...v0.15.1
[dekopon-chart-0.8.1]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.8.0...dekopon-chart-0.8.1
[0.15.0]: https://github.com/dekopon-agents/dekopon/compare/v0.14.0...v0.15.0
[dekopon-chart-0.8.0]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.7.0...dekopon-chart-0.8.0
[0.14.0]: https://github.com/dekopon-agents/dekopon/compare/v0.13.0...v0.14.0
[dekopon-chart-0.7.0]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.6.0...dekopon-chart-0.7.0
[dekopon-chart-0.6.0]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.5.0...dekopon-chart-0.6.0
[0.13.0]: https://github.com/dekopon-agents/dekopon/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/dekopon-agents/dekopon/compare/v0.11.1...v0.12.0
[dekopon-chart-0.4.0]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.3.0...dekopon-chart-0.4.0
[0.11.1]: https://github.com/dekopon-agents/dekopon/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/dekopon-agents/dekopon/compare/v0.10.0...v0.11.0
[dekopon-chart-0.2.1]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.2.0...dekopon-chart-0.2.1
[0.10.0]: https://github.com/dekopon-agents/dekopon/compare/v0.9.0...v0.10.0
[dekopon-chart-0.2.0]: https://github.com/dekopon-agents/dekopon/compare/dekopon-chart-0.1.0...dekopon-chart-0.2.0
[0.9.0]: https://github.com/dekopon-agents/dekopon/compare/v0.8.1...v0.9.0
[0.8.1]: https://github.com/dekopon-agents/dekopon/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/dekopon-agents/dekopon/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/dekopon-agents/dekopon/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/dekopon-agents/dekopon/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/dekopon-agents/dekopon/compare/v0.4.0...v0.5.0
[dekopon-chart-0.1.0]: https://github.com/dekopon-agents/dekopon/releases/tag/dekopon-chart-0.1.0
[0.4.0]: https://github.com/dekopon-agents/dekopon/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/dekopon-agents/dekopon/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/dekopon-agents/dekopon/releases/tag/v0.2.0
