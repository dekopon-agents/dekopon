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

[Starter](../README.md#try-it) sends the key only to `api.example.com`. Exact logins override
`*.example.com`, which allows HTTPS on port 443 at every subdomain depth except the apex.

1. Create `secret-map.yaml` (`0600`) beside `broker.yaml`. Choose an absolute key path
   in a broker-writable directory.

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

2. Copy [http-probe](../examples/providers/http-probe-provider.wasm) into `providers`. Merge into `broker.yaml`.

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

3. From `broker.yaml`'s directory as the broker user, paste the key when prompted.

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

Repeat step 3 to rotate. To revoke, remove the permit first to prevent anonymous requests.
Remove both DRNs from agent and map, then any empty map and its reference. Delete and revoke the key.

For private APIs, skip step 3. Substitute the [Backstage signing source](#bootstrap-and-renew-broker-logins).
Bind `operation: api.read` to `/v1`. Verify audience `https://api.example.com` at the API.
Scope CA trust to that origin in `broker.yaml`. Restart after CA changes.

```yaml
http:
  nonPublicHttps: [api.example.com:443]
  hostCABundles: {api.example.com: /run/keys/api-ca.pem}
```

For RFC 8693, register a public client. Trust the issuer for audience `https://sso.example.com`.
Map `sub`, `act.sub` and `operation` to roles. Exclude the exchange endpoint from grants.
Add the exchange under `source`.

```yaml
exchange:
  tokenEndpoint: https://sso.example.com/token
  clientId: example-cli
  scope: openid groups
  parameters: {connector_id: dekopon}
```

For S3, publish OIDC discovery and JWKS. Register the issuer in IAM. Scope `ReadReports` trust for
`sts:AssumeRoleWithWebIdentity` to that issuer, audience `https://sts.us-east-1.amazonaws.com`
and subject `drn:principal:alice`. Grant only `s3:GetObject` on `arn:aws:s3:::example-bucket/reports/*`.
Injected text can exercise it.

List this login for the agent's provider. Match capability and host.
Even for defaults, the provider names login, service (`s3`) and region (`us-east-1`).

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

## Bootstrap and renew broker logins

In [Kubernetes](deploy.md#kubernetes), create Secret `broker-config` with [broker.yaml](../examples/broker-logins/broker.yaml),
[policies.cedar](../examples/broker-logins/policies.cedar) and the [map](../examples/broker-logins/secret-map.yaml.example)
as `secret-map.yaml`. Adapt the [values](../examples/broker-logins/values.yaml).
Package [Backstage](https://github.com/dekopon-agents/dekopon-provider-backstage#operator-contract)
beside HTTP Probe in the broker image. Injected text can use Alice's grants and subscription quota.

- **Kubernetes.** Apply [RBAC](../examples/broker-logins/token-request.yaml) in `dekopon`.
  The projected identity can request tokens for `inventory-reader`. At Inventory, verify
  cluster issuer, audience and expiry. Grant that account only item reads.
- **Backstage.** Put the RSA private PEM in Secret `backstage-signing`. Publish its public JWK
  (SHA-256 thumbprint as `kid`) at the mapped JWKS URL. Verify signature, mapped issuer,
  audience `https://backstage.example.com`, lifetime ≤15 seconds and `backstage.read` for search.
  Leave `/api/knowledge-rag/` (`backstage.bedrock`) ungranted.
- **OAuth.** Seed Secret `reports-login` from the public client's raw refresh token file.
  The broker reuses its rotated record until the seed changes.
  To reauthorize, replace the seed and restart the pod.
- **ChatGPT.** Run the [login and piped export](deploy.md#kubernetes) separately from the gateway.
  Use the same broker-only `--auth-file` twice, adding `--secret-name broker-chatgpt` on export.
  To reauthorize, repeat both commands. Enable `broker.chatgpt.reseed` for one rollout, then disable it.

Both renewed records survive restarts on the claim. Never restore stale seeds.

## `secret.use` and public DRNs

Listing logins blocks unbound hosts. For anonymous access, use `sink: none` without `source`.
Defaults have a built-in permit. Plain lists give one default followed by picks.
Use `{pick: [...]}` for no default.

Picks require bindings and explicit permits. As [thread reader](#limit-reads-to-the-current-thread), append
`--bearer drn:secret:slack/archive`.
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

In [vm-login](../examples/vm-login/), only `builder`'s VMs use Claude.
Use a runner that reads `x-dekopon-egress-push`. Neither agent nor VM sees the token.
Anyone granted `builder`'s VM commands can spend it.

## Each outbound request is checked again

Providers choose requests after authorization. Before injecting credentials, the
[host](../crates/dekopon-http-host/src/lib.rs) checks method, host, count and byte limits,
then asks Cedar again with `context.request` added.

Only a [`forbid`](../crates/dekopon-policy/src/request.rs) starting with `when { context has request }`
may inspect it. Unreadable bodies become opaque strings, so field tests error and deny.
Use `unless` allowlists. Dropped JSON `null` members and cross-type comparisons can bypass `when … !=`.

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
