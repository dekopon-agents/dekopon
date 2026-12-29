# Authorization

List what each person may do on each route, and every web call no login open to them is listed for:

```console
dekopon-console access gatewayd.yaml broker.yaml --store DIR
```

`DIR` is the folder `dekopon-brokerd check --store` filled. Wildcards cover chats left after earlier
routes and named rooms. Reminders and jobs may differ. A login's hosts, methods and paths aren't
compared, and each request is [checked again](#each-outbound-request-is-checked-again).

## Cedar decides who; constraint sets decide how far

[Cedar](../crates/dekopon-policy) decides whether a principal may act on a resource in context.
It cannot add hosts, raise limits or bind credentials.

A capability without a constraint set is denied before Cedar runs. Checks, digests and
their jobs may only read because they run unattended. Storage needs a chat scope. Space storage
requires a mapped channel. Agent and instance storage are unavailable in mapped channels and their
wakes, except as a named memory. What a turn reads there stays in the room's history.

The gateway owns the catalog. Misspelled agents match nothing.

## Subjects, attestation and principals

The broker checks the gateway's Unix peer UID. The gateway attests to sender, agent and chat.
Its grant must cover every subject form. The [subject map](../crates/dekopon-brokerd/src/config.rs)
must match at least one and resolve all matches to one principal.

Pin the gateway (`context.via`) and agent (`context.agent`) so a second gateway or agent inherits
nothing. Every action requires both. A direct peer lacks `via` and fails Cedar's schema check.

In channels mapped to a `space` principal, Cedar must allow both person and space.
Wakes created there run as the space alone, except for watched comments. Those require
both the writer and the space.

## Tool lists

Grant `agent.prompt` separately. Lists add Cedar permits. In `team` and its threads,
`[read]` replaces Alice's list. Bob keeps his. `[]` grants nothing.

```yaml
toolSets:
  read:    {agents: [reviewer], actions: ["gh:read-only"], login: drn:secret:github/public}
  comment: {agents: [reviewer], actions: [gh.issue.comment]}
principals:
  alice: {subjects: ["drn:slack:user:t0123abc:ualice"], use: [read, comment]}
  bob:   {subjects: ["drn:slack:user:t0123abc:ubob"], use: [read]}
rooms:
  team: {transport: work, id: c0123abcd, use: {alice: [read]}}
```

## Conversation attributes

Guard optional [conversation attributes](../crates/dekopon-policy/src/lib.rs) with `has`
or Cedar rejects the policy.

| Transport | `container` | `id` | `thread` |
|---|---|---|---|
| [Slack](../crates/dekopon-gatewayd/src/transport/slack.rs) | team | channel | thread root timestamp (a top-level message is its own root); none in classic DMs |
| [Discord](../crates/dekopon-gatewayd/src/transport/discord.rs) | guild; none in a DM | channel or thread parent | the thread's channel id |
| [Telegram](../crates/dekopon-gatewayd/src/transport/telegram.rs) | none | chat | topic |
| [WhatsApp](../crates/dekopon-gatewayd/src/transport/whatsapp.rs) | `waba_id:phone_number_id` | sender | none |
| [GitHub](../crates/dekopon-gatewayd/src/transport/github.rs) | owner | `owner.repo` | issue, pull request or discussion number, else [`repository`](../crates/dekopon-core/src/github.rs) |
| [Fauxlack](../crates/dekopon-gatewayd/src/transport/fauxlack.rs) | server | channel | thread |

Limit pull-request comments to one Slack thread.

```cedar
@id("comments-stay-in-one-thread")
forbid(principal, action == Dekopon::Action::"gh.pull-request.comment", resource)
unless { context has transportKind && context.transportKind == "slack"
      && context has conversation && context.conversation has container
      && context.conversation has thread
      && context.conversation.container == "t0123abcd"
      && context.conversation.id == "c0123abcd"
      && context.conversation.thread == "1761900000.000100" };
```

Timestamps are unique only within a channel. This rule leaves Slack replies unrestricted.

## Limit GitHub watches

Use lowercase names. Allowing an owner includes private repositories. Run links omit `number`.
Reminders and script watches have no event.

```cedar
@id("watch-two-repositories")
forbid(principal,
       action in [Dekopon::Action::"gateway-actions.subscribe",
                  Dekopon::Action::"gateway-actions.follow",
                  Dekopon::Action::"gateway-actions.follow-comments",
                  Dekopon::Action::"gateway-actions.deliver-wake"],
       resource)
when { context has event
    && !(context.event.source == "github" && context.event.owner == "acme"
      && ["widget", "tools"].contains(context.event.repo)) };
```

Anyone who can read the watching conversation can read answers, even in a DM with someone
other than the writer. The watch note and shared history can steer the writer's credentials.
Delivery needs the saved watch owner's permission. Posting to GitHub needs a separate grant.

Upgrade the broker, [gateway actions](../examples/providers/gateway-actions/broker.yaml) and
gateway together. Include issue comments in the webhook and its `receives`. Allow the gateway
to attest `drn:github:user::*` and `drn:github:user-id::*` alongside the destination. Map the
writer by number so a reused login cannot inherit access.

```yaml
principals:
  alice: {subjects: ["drn:github:user-id::42"]}
```

With ordinary watch and room permissions in place, allow comment intake only here.
Grant the writer a prompt there. Apply the same conditions to any tools the writer needs.

```cedar
@id("widget-comments")
permit(principal, action == Dekopon::Action::"gateway-actions.follow-comments",
       resource == Dekopon::Provider::"gateway-actions")
when { context.via == "gateway" && context.agent == "reviewer"
    && context has transport && context.transport == "team-chat"
    && context has conversation && context.conversation.id == "c0123abc"
    && context has event && context.event.owner == "acme"
    && context.event.repo == "widget" && context.event has number && context.event.number == 17 };

@id("widget-writer")
permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"reviewer")
when { context.via == "gateway" && context.agent == "reviewer"
    && context has transport && context.transport == "team-chat"
    && context has conversation && context.conversation.id == "c0123abc"
    && context has comment && context.comment.owner == "acme"
    && context.comment.repo == "widget" && context.comment.number == 17 };
```

Saved watches stay quiet for comments until renewed with `--comments`. Before rollback,
drain replies and jobs and cancel every watch that ever enabled comments. Older gateways cannot read
queued comments or their remembered IDs. Remove the new grant and declaration and roll
back all three together.

## Limit reads to the current thread

Copy [broker.yaml](../examples/thread-reader/broker.yaml),
[policies.cedar](../examples/thread-reader/policies.cedar) and the
[map](../examples/thread-reader/secret-map.yaml.example), as `secret-map.yaml`, all mode `0600`.
Replace the UID, Slack IDs and paths. Use one workspace's credentials.
Ask the agent for replies in a Slack thread.

```sh
httpprobe fetch --uri 'https://slack.com/api/conversations.replies?limit=5'
```

`requestTemplates` pins method and path. The broker fills `channel` and `ts` from the attested
channel and thread, refusing threadless calls. Providers control `limit`, `cursor` and
permitted headers. The broker rejects other provider query keys (including pinned ones) and GET
bodies. For [path slots](../crates/dekopon-capability/src/template.rs) like
`/channels/{conversation.apiChannel}/messages`, the broker replaces the provider's literal placeholder.

| Reads only | All provider actions, including writes |
|---|---|
| `action in Dekopon::Action::"http-probe:read-only"` | `action in Dekopon::Action::"http-probe:*"` |

## Give one agent a login

The broker adds a key to [starter](../README.md#try-it)'s requests to `api.example.com`.
Neither the agent nor other subdomains get the key. The exact login takes precedence over
`*.example.com`, which covers HTTPS on port 443 at any depth below `example.com`, excluding
the domain itself. Only grant it if every subdomain may receive requests.

1. Add both entries to `secret-map.yaml` beside `broker.yaml` (mode `0600`). Choose an absolute
   key path in a directory writable by the broker.

   ```yaml
   apiVersion: dekopon.dev/secret-map/v1alpha1
   mapRevision: first-login
   secrets:
     - drn: drn:secret:example/api-key
       source: {kind: secureFile, path: /path/to/api-key}
       destinations: [api.example.com]
       bindings:
         - id: example-api
           capabilities: [http-probe.fetch]
           sink: httpBearer
           allowedHosts: [api.example.com]
           allowedMethods: [GET]
           allowedPaths: [{match: segmentPrefix, path: /v1}]
           allowQuery: true
     - drn: drn:secret:example/download
       destinations: ["*.example.com"]
       bindings:
         - id: download
           capabilities: [http-probe.fetch]
           sink: none
           allowedHosts: ["*.example.com"]
           allowedMethods: [GET]
           allowedPaths: [{match: segmentPrefix, path: /}]
           allowQuery: true
   ```

2. Copy `http-probe-provider.wasm` from `examples/providers` into `providers`, and merge this into
   `broker.yaml`. List both DRNs (Dekopon resource names) under `default`.

   ```yaml
   secretMapPath: secret-map.yaml
   providers:
     - providers/http-probe-provider.wasm
   capabilities:
     http-probe:
       constraints:
         timeoutMs: 10000
         http:
           allowedHosts: [api.example.com, "*.example.com"]
           allowedMethods: [GET]
           maxRequests: 1
           maxRequestBytes: 16384
           maxResponseBytes: 1048576
       capabilities:
         http-probe.fetch: {}
   agents:
     starter:
       credentials:
         http-probe:
           default: ["drn:secret:example/api-key", "drn:secret:example/download"]
   ```

3. As the broker's account, in `broker.yaml`'s folder, run this and paste the key:

   ```sh
   dekopon-brokerd --config broker.yaml secret set drn:secret:example/api-key
   ```

4. Add this to `policies.cedar`:

   ```cedar
   @id("starter-fetches")
   permit(principal == Dekopon::Principal::"alice",
          action == Dekopon::Action::"http-probe.fetch",
          resource == Dekopon::Provider::"http-probe")
   when { context.via == "dekopon-gatewayd" && context.agent == "starter" };
   ```

5. In `catalog.yaml`, let the agent's `instructions` use `httpprobe fetch --uri <url>`. The
   starter's allow only `probe upper`.

6. Run `dekopon-brokerd check --materialized broker.yaml`. Restart the broker for the new provider,
   then ask:

   ```sh
   dekopon-gatewayd fauxlack post --from alice --in dalice 'run `httpprobe fetch --uri https://api.example.com/v1/me` and quote it'
   ```

Rotate the key with step 3. To revoke access, remove the permit first so requests cannot go
out unauthenticated. Remove both DRNs from the agent and map. If that empties the map,
delete it and the `secretMapPath` line. Delete `api-key` and revoke the key.

## `secret.use` and public DRNs

Defaults have a built-in permit. Once an agent lists a login, unbound hosts are refused.
For a host that needs no login, use `sink: none` without a `source`.
A plain list makes the first login the default and the rest picks. Write `{pick: [...]}` to
remove the default without promoting a pick.

As `reader`, append `--bearer drn:secret:slack/archive`. A pick requires an owner grant
(`reader-may-select-archive`) and a binding. An open default always goes first; with none open, the
only open pick goes without being named.
Refusals conceal which unlisted names exist, but a public DRN can reveal its purpose. `--help` lists
the speaker's own logins, and a shared chat keeps that list for everyone in it.

For two GitHub organizations, install the app in each and create one `githubApp` entry per
installation. Both reach one host, so list one as the default and the other under `pick`, chosen with
`--secret` ([GitHub provider README](https://github.com/dekopon-agents/dekopon-provider-gh#readme)).

## Message and mail agents

Constrain each capability, bind it to the control signing key
([message](../examples/providers/gateway-control/message-binding.yaml),
[mail](../examples/providers/gateway-control/mail-bindings.yaml)) and adapt the permits
([message](../examples/providers/gateway-control/message.cedar),
[mail](../examples/providers/gateway-control/mail.cedar)).
Injected text can steer the sender's running subagents, start turns as that sender from background
jobs and redirect mail readers. Without the example `forbid`, senders list and reach every mailbox.

Anyone sharing history can resume a finished subagent under their own grants. It retains what it
read for earlier speakers, including mail. Grant `mail.read` only in direct messages.
Only each run's owner can direct it, stop it or read its log.

## Give one agent's VMs a login

In [`examples/vm-login`](../examples/vm-login/), only `builder`'s VMs use the Claude login. The
broker sends it to vm-runner in `x-dekopon-egress-push`, so the runner must be a version that reads
that header. The agent and the VM never see the token, but anyone allowed to run `builder`'s VM
commands can spend it.

## Each outbound request is checked again

A capability decision says nothing about what the provider will send, so every HTTP request passes,
in order, the constraint set's method, host, count and byte limits; a second Cedar decision on the
same principal, action and context plus `context.request`; and then credential injection
(`crates/dekopon-http-host/src/lib.rs`).

Only a `forbid` whose first condition is `when { context has request }` may read `context.request`
(`crates/dekopon-policy/src/request.rs`), so this layer only narrows what the capability decision
allowed. A body Cedar can't read enters as an opaque string, so a forbid that tests a body field
errors and denies. Write body fences as allowlists with `unless`: a JSON `null` member is dropped and
`==` across types is false, so a `when … !=` fence lets both through.

For `github.com` and `api.github.com`, `context.request.github.owner` and `.repo` are lowercase names
supplied in the request; `context.github` is the incoming webhook. `context.request.github` is absent
when the request names no valid owner, as in `/repositories/<id>`. GraphQL names come from
`variables`, which the query may ignore. A missing or incorrect name can leave an existing permit in
effect, so deny `/graphql` where the owner must hold.

Upstream token scope bounds effects.

## Example

Pull-request comments must name `dekopon-agents` as owner:

```cedar
@id("comments-stay-in-dekopon-agents")
forbid(principal, action == Dekopon::Action::"gh.pull-request.comment", resource)
when { context has request }
unless { context.request has github && context.request.github.owner == "dekopon-agents" };
```
