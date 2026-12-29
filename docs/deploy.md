# Deploy

Kubernetes is preferred. The Mac path serves people moving from OpenClaw or Hermes.

## Shapes

| Shape | For | Trade |
|---|---|---|
| [One account](#one-account) | a personal Mac | no `sudo`; [scoping, not separation](security-model.md#current-local-process-boundary) |
| [Two accounts](#two-accounts) | a shared host | separation; every edit needs `sudo` |
| [Kubernetes](#kubernetes) | teams | separation |

## Route and model limits

For each limit, raise for wiggle room, lower to tighten the leash.

For hosted OpenAI reasoning models, set `generation.tokenParam: maxCompletionTokens`.

## Configure chat actions

Use the [follow](../examples/slack/follow.md), [gateway actions](../examples/providers/gateway-actions/)
and [Slack trigger](../examples/slack/message-trigger.md) examples. A route's Slack channel ID
carries its threads.

## Files

Each daemon normally [refuses](../crates/dekopon-core/src/trusted_file.rs) symlinks, extra hard
links and files another UID owns. Settings files must clear group and world write bits.

Both daemons accept settings through trusted
[read-only projections](../crates/dekopon-core/src/projection.rs), including root-owned Kubernetes
ConfigMaps and their symlinks. Outside projections, only the gateway accepts root-owned regular
settings files when their parent directory is on a read-only mount. The gateway also accepts
root-owned skill folders on read-only mounts.

Directories above the socket, providers and storage must clear group and world write bits unless
sticky. Those above `--env-file` and `--log-file` must belong to root or the daemon.

## When dekopon refuses its settings

A refused start prints the reason and exits 1. A refused reload keeps the running settings.
Both log why. Configured telemetry also gets the reason unless startup couldn't read settings.
Dekopon raises no alarms. Set two alerts.

- **Process down.** Monitor systemd or Kubernetes' available replicas. A failed broker may never log.
- **The log says `broker.reload.refused` or `gateway.reload.refused`**, until
  `broker.reload.recovered` or `gateway.reload.recovered`; the gateway's never reaches telemetry.

Run both `check`s before deploying.
The broker checks declared HTTP and storage needs by interface only. Verify attachment permissions, storage write access, hosts and methods separately.

## Kubernetes

In CI, check the secret map against mounted paths, including logins on state volumes.

```console
printf '%s\n' /etc/dekopon/bootstrap /etc/dekopon/private/key > mounts.txt
dekopon-brokerd check broker.yaml --mounted-files mounts.txt
```

```console
helm upgrade --install dekopon oci://ghcr.io/dekopon-agents/charts/dekopon \
  -n dekopon --create-namespace -f my-values.yaml
```

For chat, enable the gateway in [`values.yaml`](../charts/dekopon/values.yaml) and supply the files
and credentials shown in [`examples/conditional-write`](../examples/conditional-write/).

The [sample](../charts/dekopon/values-pr-summarizer-linter.yaml) lets its agent read and comment in
`example-org`; its [`forbid`](authorization.md#example) refuses every other organization. Change or
add one in the `unless` line; the token and secret map must allow it too.

- **The broker must map the gateway.** The gateway runs as UID 65533 and the broker as 65532. With
  `broker.configDirectory.peers` the chart renders that mapping, with the gateway's `attestor`
  grant. Inline configuration writes it into the broker's `identities` itself and sets the gateway's
  `broker.socketPath: /run/dekopon/broker.sock` and `broker.serverUid: 65532`; otherwise the broker
  refuses the gateway.
- **Broker file updates.** The broker reloads projected files, `broker.d` included. Restart the pod
  for [other edits](#mac) and credentials copied by init. `prepare-files` needs
  `CHOWN` and `FOWNER` to create owner-only credential files. Admit it with Pod Security `baseline`.
- **The image's providers belong to `65532`**, and the broker loads only components it owns.
- **A hook Job syncs the provider set.** With `broker.providerSet` and `broker.providerSync`, a
  Job attaches components to an existing state claim before startup.
- **Seed ChatGPT once from a workstation.**

  ```console
  dekopon-gatewayd auth chatgpt login
  dekopon-gatewayd auth chatgpt export --expose-credential --namespace dekopon | kubectl apply -f -
  ```

  Set `gateway.chatgpt.enabled` and `existingSecret: dekopon-chatgpt-auth`. Tokens rotate on the
  state claim. Never restore the old Secret. For a new login, set `gateway.chatgpt.reseed: true`
  for one roll. Log the broker in separately.

## Mac

[Give one agent a login](authorization.md#give-one-agent-a-login), and copy the
[thread reader](authorization.md#limit-reads-to-the-current-thread) to limit what it reads.

On Apple silicon:

```console
brew install dekopon-agents/tap/dekopon
brew pin dekopon
```

The pin keeps `brew upgrade` away from running services. Anything running as your login can replace
Homebrew's binaries; the release archives can be installed root-owned instead. Start each daemon
with `--log-file`, since launchd never rotates stdout, and keep the Mac awake. The broker applies an
edited secret map, policy file, or `broker.yaml` peers, people, agents, capabilities or `strict`
within seconds. Any other edit needs a restart, and blocks these until then: providers, their
settings, lock and compilation, CA bundles, the socket path, and HTTP, limit, asset, storage, chat
memory and telemetry settings.

### One account

The gateway and anything else running as you can read the credentials and rewrite policy.

1. Keep the secret map, credentials, the socket, the journal and logs in a `0700` directory the
   checkout ignores.
2. Map only your UID in the broker's `identities`, as `dekopon-gatewayd` with its `attestor` grant;
   the gateway's `broker.serverUid` defaults to its own UID.
3. Run both once in the foreground, since under `KeepAlive` a refused start only loops, then
   install two LaunchAgents with `KeepAlive`, `Umask` 63 and an `ExitTimeOut` above the shutdown
   grace.
4. To restart, run both `check`s, then `launchctl bootout gui/$UID/<label>` the gateway, then the
   broker, waiting until `launchctl print` fails, since `bootout` returns first. Then `launchctl
   bootstrap gui/$UID` the broker, wait for `dekopon-brokerd probe --socket <path>`, and bootstrap
   the gateway.

LaunchAgents run only while you are logged in; FileVault blocks automatic login.

### Two accounts

As an administrator:

1. Create a group, such as `dekopon-ipc`, and two hidden non-login accounts in it, `_dekopon_broker`
   and `_dekopon_gateway`.
2. Give each account a `0700` directory, and the broker a `0710` socket directory in the group. An
   old Homebrew under `/usr/local` often leaves `/usr/local/etc` or `/usr/local/var` owned by your
   login, failing the [ancestor check](#files).
3. Create each credential file empty, `0600`, owned by its daemon, then edit it with
   `sudo -u <account> -e`: chat and model tokens in the gateway's `--env-file`, provider
   secrets [in the broker's](authorization.md#give-one-agent-a-login).
4. Map both UIDs in the broker's `identities`, the gateway's and its own for `probe`, and set the
   gateway's `broker.serverUid`.
5. Run each daemon's `check` as its account, then both once in the foreground.
6. Install two LaunchDaemons with `UserName`, `KeepAlive`, and an `ExitTimeOut` above the shutdown
   grace. Load the broker, wait for `dekopon-brokerd probe --socket <path>`, then the gateway. At
   boot the order is arbitrary; `KeepAlive` relaunches a gateway that found no broker.

## Slack

For Socket Mode DMs, copy [slack.yaml](../examples/standalone-gateways/slack.yaml) and
[catalog.yaml](../examples/native-readonly/catalog.yaml) together (mode `0600`).
Keep durable storage for catch-up.

1. Copy the [manifest](../examples/slack/manifest.yaml), choose optional
   [Follow](../examples/slack/follow.md) and canvas permissions, then [create the app](https://api.slack.com/apps).
2. Under **Basic Information → App-Level Tokens**, generate a `connections:write` token
   (`xapp-…`) for `SLACK_APP_TOKEN` (socket).
3. Install under **OAuth & Permissions**. Put the bot token (`xoxb-…`) in `SLACK_BOT_TOKEN`
   (Web API). Supply both through the gateway's `--env-file` or Kubernetes
   `gateway.env` Secret references.
4. Save scope changes and reinstall per workspace. Check **Event Subscriptions**.
   Call `auth.test` with that bot token. Verify `team_id` and compare requested scopes with
   the [`x-oauth-scopes` header](https://docs.slack.dev/authentication/installing-with-oauth/).
   Reinstalling can retain earlier grants.

For canvases, configure the [Slack provider](https://github.com/dekopon-agents/dekopon-provider-slack#readme),
broker credential binding and Cedar grants separately.

Use **Copy member ID** and `app.slack.com/client/T…/C…` (team/channel) for
`drn:slack:user:T…:U…` and `drn:slack:*:T…:*`.

## Upgrades

Upgrade both daemons together from one release; their protocol has no cross-release negotiation.

1. Validate both configurations with the new `dekopon-brokerd check` and `dekopon-gatewayd check`.
   With credential files installed, add `--materialized` to the broker check.
2. Stop the gateway, then the broker.
3. Replace both binaries; with a managed provider set, run the new broker's `provider precompile`.
4. Start the broker, wait for its `probe`, then start the gateway.

`helm upgrade` does this in one pod, broker first and last; `configCheck.enabled` runs both checks
before the release applies. With Homebrew, step 3 is `brew unpin dekopon && brew upgrade dekopon &&
brew pin dekopon`, which deletes the previous keg: keep the previous release archive. On one
account, steps 2 and 4 are its [restart](#one-account) order.

For rollback, repeat with the previous binaries, configuration and provider lock.

- `precompile` prunes components compiled for other engines, so the old broker needs its own run.
- The gateway deletes unreadable journals. Once a release adds an entry kind, every earlier
  release deletes chat histories containing it on rollback. Change the format only for good
  reason and explain why in the changelog.
- `helm rollback` skips the pre-upgrade hooks; `helm upgrade` to the previous chart version runs
  them.
