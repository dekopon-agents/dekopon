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

Each daemon [refuses](../crates/dekopon-core/src/trusted_file.rs) a symlink, a second hard link,
or a file another UID owns. The daemons accept read-only projections for configuration sources.
The gateway also accepts root-owned files on a read-only mount. Configuration and policy must
clear group and world write bits. Local secret maps, credential files and `--env-file` must be
`0600`. Directories above the socket, providers and storage must clear group and world write bits
unless sticky. Directories above `--env-file`
and `--log-file` must belong to root or the daemon. macOS refuses a socket path of 104 bytes or more.

## When dekopon refuses its settings

A refused start exits 1. A refused reload keeps the running settings. Both log the reason; a refused
start also prints it. Telemetry gets it too, unless a start couldn't read the settings naming the
collector. Dekopon needs no telemetry for this and raises no alarms: that's for whoever runs it. Two
cover this:

- **The process isn't up.** Ask what started it, such as systemd or Kubernetes' available replicas.
  A broker that never came up can't always say so.
- **The log says `broker.reload.refused` or `gateway.reload.refused`.** The new settings aren't in
  effect. `broker.reload.recovered` and `gateway.reload.recovered` end it; the gateway's never
  reaches telemetry.

Run both `check`s before a deploy to catch most refusals.

## Kubernetes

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
- **Broker file updates.** The broker reloads its own projected configuration (including
  `broker.d`), policy and secret maps. Restart the pod for restart-required changes and credentials
  copied by init. `prepare-files` needs
  `CHOWN` and `FOWNER` to create owner-only credential files. Admit it with Pod Security `baseline`.
- **The image's providers belong to `65532`**, and the broker loads only components it owns.
- **A hook Job syncs the provider set.** With `broker.providerSet` and `broker.providerSync`, a
  Job attaches components to an existing state claim before startup.
- **Show access changes before merge.** Run `dekopon-brokerd check --provider-set … --store …`
  over a fresh copy of the deployed lock and store; the check advances it. `accessChanges` lists
  what the sync will refuse. Read them, then set `broker.providerSync.acceptAccessChange` to the
  hash, approving only that lock transition. `compared: false` means unknown.
- **Seed ChatGPT once from a workstation.** The gateway uses `dekopon-model-auth`.

  ```console
  dekopon-gatewayd auth chatgpt login
  dekopon-gatewayd auth chatgpt export --expose-credential --namespace dekopon | kubectl apply -f -
  ```

  Set `gateway.chatgpt.enabled` and `existingSecret: dekopon-chatgpt-auth`. Tokens rotate on the
  state claim. Never restore the old Secret. For a new login, set `gateway.chatgpt.reseed: true`
  for one roll. Log the broker in separately.

## Mac

Copy the [thread reader](authorization.md#limit-reads-to-the-current-thread) to limit requests,
grant reads without writes and give one agent a different credential.

On Apple silicon:

```console
brew install dekopon-agents/tap/dekopon
brew pin dekopon
```

The pin keeps `brew upgrade` away from running services. Anything running as your login can replace
Homebrew's binaries; the release archives can be installed root-owned instead. Dekopon creates no
accounts or services. Start each daemon with `--log-file`, since launchd never rotates stdout, and
keep the Mac awake. The broker reloads an edited secret map, policy file or `broker.yaml` key listed
in `SWAP` ([`config.rs`](../crates/dekopon-brokerd/src/config.rs)) within seconds, and refuses any
other change until a restart.

### One account

Both daemons run as your login, so you edit configuration in place and an agent running as you
can read it. The gateway and anything else running as you can read the credentials
and rewrite policy.

1. Keep the secret map, credentials, the socket, the journal and logs in a `0700` directory the
   checkout ignores; git writes tracked files `0644`.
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

Every edit goes through `sudo`, since a file must belong to the daemon that reads it. As an
administrator:

1. Create a group, such as `dekopon-ipc`, and two hidden non-login accounts in it, `_dekopon_broker`
   and `_dekopon_gateway`.
2. Give each account a `0700` directory, and the broker a `0710` socket directory in the group. An
   old Homebrew under `/usr/local` often leaves `/usr/local/etc` or `/usr/local/var` owned by your
   login, failing the [ancestor check](#files).
3. Create each credential file empty, `0600`, owned by its daemon, then edit it with
   `sudo -u <account> -e`: chat and model tokens in the gateway's `--env-file`, provider
   secrets in the files the broker's secret map names. The broker reads no credential from its
   environment.
4. Map both UIDs in the broker's `identities`, the gateway's and its own for `probe`, and set the
   gateway's `broker.serverUid`.
5. Run each daemon's `check` as its account, then both once in the foreground.
6. Install two LaunchDaemons with `UserName`, `KeepAlive`, and an `ExitTimeOut` above the shutdown
   grace. Load the broker, wait for `dekopon-brokerd probe --socket <path>`, then the gateway. At
   boot the order is arbitrary; `KeepAlive` relaunches a gateway that found no broker.

## Slack

1. Create the app from [`manifest.yaml`](../examples/slack/manifest.yaml). Without Slack's Agent
   features, [`manifest-legacy.yaml`](../examples/slack/manifest-legacy.yaml) with the transport's
   `experience: classic` and `indicators: { mode: native, cancelButton: true }` keeps a Stop
   button.
2. Generate an app-level token (`xapp-…`) with the `connections:write` scope, which no manifest can
   declare, then install the app for its bot token (`xoxb-…`).
3. Put both in the gateway's environment under the names `appTokenEnv` and `botTokenEnv` give: its
   `--env-file` on a Mac, `gateway.env` Secret references on Kubernetes.
4. A member's ID (`U…`) is under **Copy member ID** in their profile; the web client's URL,
   `app.slack.com/client/T…/C…`, shows the team ID, then the channel's. Principals and attestor
   scopes take them as `drn:slack:user:T…:U…` and `drn:slack:*:T…:*`.

## Upgrades

Upgrade both daemons together from one release; their protocol has no cross-release negotiation.

1. Run the new release's `dekopon-brokerd check` and `dekopon-gatewayd check` on the configuration
   each will serve. For a broker tree with its credential files mounted or copied into place,
   pass `--materialized` to the broker check. Start both daemons after the checks pass.
2. Stop the gateway, then the broker.
3. Replace both binaries; with a managed provider set, run the new broker's `provider precompile`.
4. Start the broker, wait for its `probe`, then start the gateway.

`helm upgrade` does this in one pod, broker first and last; `configCheck.enabled` runs both checks
before the release applies. With Homebrew, step 3 is `brew unpin dekopon && brew upgrade dekopon &&
brew pin dekopon`, which deletes the previous keg: keep the previous release archive. On one
account, steps 2 and 4 are its [restart](#one-account) order.

To roll back, run the same steps with the previous pair and the configuration and provider lock it
ran. Nothing migrates backwards:

- `precompile` prunes components compiled for other engines, so the old broker needs its own run.
- The gateway deletes a journal file it can't read, with that conversation's history.
- `helm rollback` skips the pre-upgrade hooks; `helm upgrade` to the previous chart version runs
  them.
- Rolling back undoes no external effect.
