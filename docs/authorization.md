# Authorization

List route permissions and web calls without a listed login.

```console
dekopon-console access gatewayd.yaml broker.yaml --store DIR
```

Use the `DIR` from `dekopon-brokerd check --store`. Wildcards exclude earlier routes and named
rooms. Reminders and jobs may differ. The report ignores login host, method and path limits.
[Each request is checked again](#each-outbound-request-is-checked-again).

## Cedar decides who; constraint sets decide how far

[Cedar](../crates/dekopon-policy) cannot add hosts, raise limits or bind credentials.
Missing constraint sets deny access before Cedar runs. Use a [Cedar fence](security-model.md#prompt-injection)
to limit unattended commands.

Storage requires chat scope. Only mapped channels use space storage. There and in their wakes,
agent and instance storage require named memories. Reads enter room history.

## Subjects, attestation and principals

The gateway's Unix UID needs attestation rights for every subject form.
At least one [mapping](../crates/dekopon-brokerd/src/config.rs) must match. Matches must agree.

Pin `context.via` and `context.agent` to prevent grants crossing gateways or agents.
Direct peers lack the required `via`.

Mapped channels require permits for space and speaker (the writer for watched comments).
Other wakes there run as the space.

## Tool lists

Define `gh:reads` once for tool lists and Cedar (`action in Dekopon::Action::"gh:reads"`).
Changing the group changes every rule and login grant that uses it.
The wildcard `gh:*` includes writes.

Grant `agent.prompt` separately. Lists add Cedar permits. In `team` and its threads,
only Alice's list changes. `[]` grants nothing.

```yaml
actionGroups:
  gh:reads: [gh.repo.read, gh.issue.read, gh.issue.list]
toolSets:
  read:    {agents: [reviewer], actions: ["gh:reads"], login: drn:secret:github/public}
  comment: {agents: [reviewer], actions: [gh.issue.comment]}
principals:
  alice: {subjects: ["drn:slack:user:t0123abc:ualice"], use: [read, comment]}
  bob:   {subjects: ["drn:slack:user:t0123abc:ubob"], use: [read]}
rooms:
  team: {transport: work, id: c0123abcd, use: {alice: [read]}}
```

## Conversation attributes

Cedar requires `has` for optional [conversation attributes](../crates/dekopon-policy/src/lib.rs).

| Transport | `container` | `id` | `thread` |
|---|---|---|---|
| [Slack](../crates/dekopon-gatewayd/src/transport/slack.rs) | team | channel | thread root timestamp (a top-level message is its own root) |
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

Timestamps are channel-specific. Slack replies remain unrestricted.

## Limit GitHub watches

Use lowercase names. Owner grants include private repositories. Run links omit `number`.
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

The watch owner's grants control delivery. Everyone there sees replies, including DM subscribers.
Unregistered comments wait silently as quotes. They can steer the next speaker's grants and credentials.
Separate repository routes still run. GitHub posting needs separate permission.

Upgrade broker, [gateway actions](../examples/providers/gateway-actions/broker.yaml) and gateway together.
Enable issue comments in the webhook and `receives`. Attest `drn:github:user::*`
and `drn:github:user-id::*`. Map writers by ID. Reassignment never transfers jobs or private history.

```yaml
principals:
  alice: {subjects: ["drn:github:user-id::42"]}
```

Keep watch and room grants. Match tool and prompt conditions.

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

Renew with `--comments`. Before rollback, drain jobs and replies, cancel watches that ever enabled comments,
remove comment grants and declarations and back up histories. Downgrade all three together.
Older gateways delete histories containing attributed quotes even after cancellation.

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

## Give one agent a login

For [starter](../README.md#try-it), only `api.example.com` receives the key. Its exact login
overrides `*.example.com`. Grant that wildcard only if every subdomain at every depth
may receive HTTPS requests on port 443. It excludes `example.com`.

1. Add both entries to `secret-map.yaml` (mode `0600`) beside `broker.yaml`. Use an absolute
   key path in a directory the broker can write to.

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

2. Copy `examples/providers/http-probe-provider.wasm` into `providers`. Merge the following
   into `broker.yaml`.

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

3. As the broker user, run this command from `broker.yaml`'s directory and paste the key.

   ```sh
   dekopon-brokerd --config broker.yaml secret set drn:secret:example/api-key
   ```

4. Add the permit to `policies.cedar`.

   ```cedar
   @id("starter-fetches")
   permit(principal == Dekopon::Principal::"alice",
          action == Dekopon::Action::"http-probe.fetch",
          resource == Dekopon::Provider::"http-probe")
   when { context.via == "dekopon-gatewayd" && context.agent == "starter" };
   ```

5. Allow `httpprobe fetch --uri <url>` in the starter's `catalog.yaml` instructions.

6. Run `dekopon-brokerd check --materialized broker.yaml`, restart the broker and test.

   ```sh
   dekopon-gatewayd fauxlack post --from alice --in dalice 'run `httpprobe fetch --uri https://api.example.com/v1/me` and quote it'
   ```

Repeat step 3 to rotate the key.

To revoke access, remove the permit first to prevent unauthenticated requests.
Remove both DRNs from the agent and map. Delete an empty map and its `secretMapPath`.
Delete `api-key` and revoke the key.

For a private API, skip step 3. Publish the broker's public key. Configure the API to trust
the issuer for audience `https://api.example.com`. Add `operation: api.read` to the `/v1` binding
and replace its source.

```yaml
source:
  kind: signedJwt
  privateKey: /run/keys/api.pem
  iss: https://issuer.example.com
  jwksUri: https://issuer.example.com/jwks.json
```

In `broker.yaml`, limit private access and CA trust to this origin. Restart after CA changes.

```yaml
http:
  nonPublicHttps: [api.example.com:443]
  hostCABundles: {api.example.com: /run/keys/api-ca.pem}
```

For RFC 8693 exchange, register a public client. Have the service trust the issuer for
audience `https://sso.example.com` and map `sub`, `act.sub` and `operation` to roles.
Configure the exchange under `source`. Exclude the endpoint from agent grants.

```yaml
exchange:
  tokenEndpoint: https://sso.example.com/token
  clientId: example-cli
  scope: openid groups
  parameters: {connector_id: dekopon}
```

For S3, publish OIDC discovery and JWKS. Register the issuer in IAM with the STS origin
as audience (`https://sts.us-east-1.amazonaws.com`). Limit `ReadReports` trust for
`sts:AssumeRoleWithWebIdentity` to that issuer, audience and subject `drn:principal:alice`.
Grant only `s3:GetObject` on `arn:aws:s3:::example-bucket/reports/*`. Injected text can
exercise the role's permissions.

Add this entry under `secrets`. List its DRN for the agent's provider and match the
capability and HTTPS host in broker grants. The provider must name the login, service
(`s3`) and region (`us-east-1`), even for a default.

```yaml
- drn: drn:secret:example/reports
  source:
    kind: signedJwt
    privateKey: /run/keys/api.pem
    iss: https://issuer.example.com
    jwksUri: https://issuer.example.com/jwks.json
    exchange:
      tokenEndpoint: https://sts.us-east-1.amazonaws.com
      roleArn: arn:aws:iam::123456789012:role/ReadReports
  destinations: [example-bucket.s3.us-east-1.amazonaws.com]
  bindings:
    - id: reports
      capabilities: [aws.get]
      sink: awsSigV4
      operation: reports.read
      allowedHosts: [example-bucket.s3.us-east-1.amazonaws.com]
      allowedMethods: [GET]
      allowedPaths: [{match: segmentPrefix, path: /reports}]
```

## `secret.use` and public DRNs

Listing logins blocks unbound hosts. For anonymous access, use `sink: none` without `source`.
Defaults have a built-in permit. A plain list makes the first login the default and the
rest picks. Use `{pick: [...]}` for no default.

Picks need a binding and explicit permit. As `reader`, append `--bearer drn:secret:slack/archive`.
Check `--help` for logins requiring a name or [role](security-model.md#test-logins).
Shared history exposes the speaker's list. Even a DRN can reveal its purpose.

Use [gh](https://github.com/dekopon-agents/dekopon-provider-gh#readme) with
[two GitHub App installations](../examples/github-app/values.yaml).
Choose [one](deploy.md#one-account) or [two](deploy.md#two-accounts) local accounts.
[Webhooks](../examples/standalone-gateways/github.yaml) are separate.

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
