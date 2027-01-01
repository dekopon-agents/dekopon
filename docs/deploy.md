# Deploy

Kubernetes is the preferred way to run Dekopon. The Mac path is for people moving from OpenClaw or
Hermes.

## Shapes

| Shape | For | What it means |
|---|---|---|
| [Kubernetes](#kubernetes) | a team | the gateway can't read provider logins or change the policy |
| [Two accounts](#two-accounts) | a shared Mac or Linux host | the same, and every edit needs `sudo` |
| [One account](#one-account) | your own Mac | no `sudo`, but anything running as you can read the logins and change the policy |

## When Dekopon refuses its settings

At startup, a daemon that refuses its settings prints the reason and exits. On a reload it keeps
running with the old ones, so nothing looks wrong. Dekopon raises no alarm in either case. Set two
alerts yourself:

- **The process is down.** Watch systemd, launchd or the Deployment's available replicas. A broker
  that fails early may never log.
- **Reload failed.** Alert on `broker.reload.monitor.failed` or `broker.reload.refused`.
  Clear the alert on a later INFO event for that broker, either `broker.reload.recovered` from the
  running process or `broker.started` from its replacement. Watch the gateway log from
  `gateway.reload.refused` until `gateway.reload.recovered` because its recovery never reaches telemetry.

One edit that needs a restart makes the broker refuse the whole reload, and every later edit waits
with it. `dekopon-brokerd check NEW --diff OLD` says whether an edit needs one.

Run both daemons' `check` before you deploy. The broker's tells you when a provider needs web access
or storage and has no grant for it at all. It doesn't tell you that a host, a method, attachments or
write access is missing, so try those.

If `gateway.started` shows `reminders.signal=SIGUSR1`, run `kubectl -n dekopon exec deployment/dekopon -c gateway -- dekopon-gatewayd waiting-reminders 1` or, on a host, `kill -USR1 "$gateway_pid"` to list reminders waiting on disabled agents in the gateway log through `gateway.reminder.waiting.count`.

## Kubernetes

The namespace must admit a root init container with `CHOWN` and `FOWNER`. Pod Security `baseline`
does, and `restricted` doesn't.

```console
helm upgrade --install dekopon oci://ghcr.io/dekopon-agents/charts/dekopon \
  -n dekopon --create-namespace -f my-values.yaml
```

Start from the [sample](../charts/dekopon/values-pr-summarizer-linter.yaml), a Slack agent that
reads and comments on pull requests in one GitHub organization. Its comments say what to create
first. Replace `example-org` in its `forbid` with your own.
[`values.yaml`](../charts/dekopon/values.yaml) explains the other settings.

With `broker.configDirectory`, the chart lets the gateway speak for every sender the broker maps.
To narrow that, turn `peers` off and write the gateway's `attestor` grant yourself. The sample's
inline settings show one.

To use a ChatGPT subscription, log in on a workstation and send the login to the cluster:

```console
dekopon-gatewayd auth chatgpt login
dekopon-gatewayd auth chatgpt export --expose-credential --namespace dekopon | kubectl apply -f -
```

Then set `gateway.chatgpt.enabled` and `existingSecret: dekopon-chatgpt-auth`. After the first
refresh, the only live login is the one on the state volume, so never put the old Secret back over
it. After a fresh login and export, enable `gateway.chatgpt.reseed` for one rollout, then turn it
off. The broker needs a login of its own.

## Mac

The [walkthrough](https://dekopon-agents.github.io/deploy/mac/) has every command for both shapes.
These are the reasons behind them:

- Pin the Homebrew formula, or `brew upgrade` replaces the programs under running services.
- Anything running as you can replace Homebrew's programs. To prevent that, install a release
  archive owned by root.
- Run both daemons in the foreground once before you hand them to launchd. Under `KeepAlive`, a
  refused start only loops.
- Give launchd an `ExitTimeOut` above the daemons' shutdown grace, or it kills them while they
  finish.
- Start them with `--log-file`, because launchd never rotates what a job prints.

### One account

The gateway, and anything else running as you, can read the logins and change the policy. Keep the
secret map, the logins, the socket, the journal and the logs in a `0700` folder that Git ignores.

To restart:

1. Run both `check`s.
2. Stop the gateway, then the broker, each with `launchctl bootout gui/$UID/<label>`. It returns
   before the job is gone, so wait until `launchctl print gui/$UID/<label>` fails.
3. Start the broker with `launchctl bootstrap gui/$UID <plist>`, and wait until
   `dekopon-brokerd probe --socket <path>` succeeds.
4. Start the gateway the same way.

LaunchAgents run only while you are logged in, and FileVault rules out automatic login.

### Two accounts

On a Mac, use LaunchDaemons under two hidden accounts that share one group for the socket. On Linux,
do the same with two systemd services. Use `sudo -u <account>` to edit private files, run `check`
and read logs.

An old Homebrew under `/usr/local` often leaves `/usr/local/etc` or `/usr/local/var` owned by you. A
daemon refuses an `--env-file` or `--log-file` below those until root owns them.

At boot, launchd starts the two in any order, and `KeepAlive` starts a gateway again that found no
broker.

## Slack

Copy [slack.yaml](../examples/standalone-gateways/slack.yaml) and
[catalog.yaml](../examples/native-readonly/catalog.yaml) into one folder, each file mode `0600`, for
an agent that answers direct messages. Keep durable storage for catch-up.

1. [Create an app](https://api.slack.com/apps) from the [manifest](../examples/slack/manifest.yaml).
   Its comments say which scopes are optional.
2. Under **Basic Information → App-Level Tokens**, generate a token with `connections:write`. It
   starts with `xapp-` and is the `SLACK_APP_TOKEN`.
3. Under **OAuth & Permissions**, install the app to the workspace. The bot token starts with
   `xoxb-` and is the `SLACK_BOT_TOKEN`. Put both in the gateway's `--env-file`, or in a Kubernetes
   Secret that `gateway.env` names.
4. For the IDs in your settings, use **Copy member ID** in a profile (`U…`) and the browser's
   address, `app.slack.com/client/T…/C…`, for the workspace and the channel. A route that names a
   channel covers its threads.

Check every installation before upgrading, since routes now cover every workspace on the app.
Reinstall after scope changes and check **Event Subscriptions**.
A reinstall can keep earlier grants, so call `auth.test` and check `team_id` and the
[`x-oauth-scopes` header](https://docs.slack.dev/authentication/installing-with-oauth/).
For canvases, bind a login to the [Slack provider](https://github.com/dekopon-agents/dekopon-provider-slack#readme)
and grant access in Cedar too.

## Upgrades

Upgrade both daemons together, from one release. Their protocol isn't kept compatible across
releases.

1. Run the new `dekopon-brokerd check` and `dekopon-gatewayd check` on your settings. Give the
   broker `--materialized` where the login files are installed. For a managed provider set, give
   it `--provider-set` and a `--store` of its own.
2. Stop the gateway, then the broker.
3. Replace both programs. For a managed set, run the new broker's `provider precompile` with your
   `--lock-file` and `--store`.
4. Start the broker, wait for its `probe`, then start the gateway.

`helm upgrade` does the rest in one pod. For the first step, turn on `configCheck.enabled` and name
the ConfigMaps to check under `configCheck.broker` and `configCheck.gateway`. The hook can spend
OpenRouter quota but skips checking broker credential files.

With Homebrew, the third is `brew unpin dekopon && brew upgrade dekopon && brew pin
dekopon`, which deletes the old version: keep its release archive if you may want to go back.

**Before you go back to an older release, copy the chat histories.** An older gateway deletes every
history that holds an entry it can't read, such as a quoted GitHub comment. If you used GitHub
comment watches, first let jobs and replies finish, cancel every watch that ever had comments on,
and remove their grants and registrations. Take `gateway-actions` back together with both daemons.

Then repeat the steps with the old programs and settings. For a managed set, run
`provider sync --locked` with the old `--provider-set`, `--lock-file` and `--store` before
`provider precompile` to fetch any providers the newer release pruned.
On Kubernetes, use `helm upgrade` to the previous chart version: `helm rollback` skips the
hooks that check the settings and fetch the providers.
