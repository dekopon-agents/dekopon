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

Entries for 0.99.0 and earlier are in [the changelog at v0.131.0](https://github.com/dekopon-agents/dekopon/blob/v0.131.0/CHANGELOG.md).
