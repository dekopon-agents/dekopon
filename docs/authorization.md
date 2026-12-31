# Authorization

Cedar policies decide who may act. The broker's constraint sets and the secret map decide how far:
which hosts, methods, sizes and login. No policy can widen them, and a capability without a
constraint set is refused before Cedar is asked.

To see what your settings add up to, for each person and place, run

```console
dekopon-console access gatewayd.yaml broker.yaml
```

The report skips reminders and jobs. A listed login can still refuse a host, method or path.

## Subjects, attestation and principals

The gateway says who sent a message, and the broker believes it for everyone its `attestor` grant
covers. Name only the workspaces you serve.

Pin `context.via` and `context.agent` in every permit. Without them, a grant meant for one agent
holds for every agent that person can reach.

In a channel mapped to a principal of its own, a call needs a permit for the channel and one for the
person speaking. Reminders and watches there run as the channel alone, except that a comment a watch
delivers needs its writer's permits too.

A tool list (`toolSets`) writes permits for you, except the one for `agent.prompt`. A group such as
`gh:reads` is shared by every rule and login that names it, so adding an action widens them all.
`gh:*` includes writes.

## Conversation attributes

A policy can pin a chat through `context.conversation`, as
[`follow.cedar`](../examples/slack/follow.cedar) does. Send one message and copy its
`conversation.container`, `conversation.id` and `conversation.thread` from the trace: on Slack, the
workspace, the channel and the thread's first timestamp. Two channels can share a timestamp, so
never pin a thread without its channel.

## GitHub watches and comments

[`watches.cedar`](../examples/providers/gateway-actions/watches.cedar) keeps watches to the
repositories you name, and lets one person's comments on one pull request reach the agent. For
comments, also turn on issue comments in the GitHub webhook and in the transport's `receives`.

- A watch fetches with its owner's grants, and everybody in that chat sees the reply. A grant for
  a whole owner includes private repositories.
- Separate repository routes still run. Posting to GitHub needs its own permission.
- Comments from people you haven't registered wait as quotes, and can steer the next speaker's
  grants and logins. Renewing without `--comments` discards waiting quotes.
- Map people by number, as `drn:github:user-id::42`. A GitHub name can pass to somebody else. If you
  narrow the gateway's `attestor`, cover both `drn:github:user::*` and `drn:github:user-id::*`, or
  it refuses them.

## Limit reads to the current thread

[`thread-reader`](../examples/thread-reader/) lets an agent read the Slack thread it's answering in
and no other. The broker fills in the channel and the thread, so injected text can't name another
one.

Copy its three files into one folder, each file mode `0600`, with `secret-map.yaml.example` as
`secret-map.yaml`. Replace the user ID, the Slack IDs and the paths, and use that workspace's own
login. Then, in a thread, ask the agent to run

```sh
httpprobe fetch --uri 'https://slack.com/api/conversations.replies?limit=5'
```

## Give one agent a login

In the [starter](../README.md#try-it), anything running as you can read the key. Use a test login.
It goes only to `api.example.com`, which stands for a service of yours that takes a bearer key.
Use its host and a path it answers in every step. The map's second entry allows every other host
under `example.com` without a login, but not `example.com` itself.

1. Create `secret-map.yaml`, mode `0600`, beside `broker.yaml`. Give the key's file an absolute
   path, in a folder the broker can write to.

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

2. Copy [http-probe](../examples/providers/http-probe-provider.wasm) into `providers`, and merge
   this into `broker.yaml`.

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

3. In that folder, as the user the broker runs as, run this and paste the key when it asks.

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

5. In the starter's `catalog.yaml`, say in its instructions that it may run
   `httpprobe fetch --uri <url>`.

6. Run `dekopon-brokerd check --materialized broker.yaml`, restart the broker and try it.

   ```sh
   dekopon-gatewayd fauxlack post --from alice --in dalice 'run `httpprobe fetch --uri https://api.example.com/v1/me` and quote it'
   ```

To change the key, repeat step 3. To take the login away, remove the permit first, or the agent's
requests can still go out without a login. Remove both names from the agent and the map. If the map
is now empty, remove it and `secretMapPath` or the broker won't start. Delete the key file and
revoke the key at the service.

### Short-lived logins

The broker can also sign or renew a login by itself. [`broker-logins`](../examples/broker-logins/)
shows how on Kubernetes. Put `broker.yaml`, `policies.cedar` and `secret-map.yaml.example` (as
`secret-map.yaml`) in the Secret `broker-config`. Adapt `values.yaml` and use an image with both
HTTP Probe and [Backstage](https://github.com/dekopon-agents/dekopon-provider-backstage#operator-contract).
Injected text can use every login you grant, ChatGPT quota included.

- **An API you run** (`signedJwt`). Publish the public half of the signing key at the `jwksUri`,
  with its SHA-256 thumbprint as `kid`. Check the signature, issuer, audience, lifetime and
  operation in the API, because nothing else does. A private address goes in the broker's
  `http.nonPublicHttps`, and a private CA in `http.hostCABundles`. Restart after changing a CA.
  For Backstage, put the RSA private PEM in Secret `backstage-signing`. Leave
  `/api/knowledge-rag/` ungranted because it spends Bedrock.
- **A token exchange** (RFC 8693, `exchange` under `signedJwt`). At the identity provider, register
  a public client, trust the broker's issuer with the token endpoint's origin as audience, and map
  `sub` (the person), `act.sub` (the agent) and `operation` to roles. Keep that endpoint out of
  every grant.
- **Kubernetes** (`kubernetesTokenRequest`). Apply the [RBAC file](../examples/broker-logins/token-request.yaml).
  At Inventory, grant `inventory-reader` only item reads and check the token's issuer, audience and expiry.
- **OAuth** (`oauth2Refresh`). Seed `reports-login` with a public client's raw refresh token. The broker keeps
  the renewed one until the seed changes, so to log in again, replace the seed and restart the pod.
- **ChatGPT** (`chatgptSubscription`). Run the [login and export](deploy.md#kubernetes) with an
  `--auth-file` of its own on both, and `--secret-name broker-chatgpt` on the export. To log in
  again, repeat both and turn on `broker.chatgpt.reseed` for one rollout.

Never put an old seed back over a renewed login.

For **AWS**, publish OIDC discovery and the public key at the issuer, and register the issuer in
IAM. Trust it for `sts:AssumeRoleWithWebIdentity` only with the audience
`https://sts.us-east-1.amazonaws.com` and the subject `drn:principal:alice`. Injected text can use
whatever the role allows, so allow little: here, `s3:GetObject` on
`arn:aws:s3:::example-bucket/reports/*`. List the login for the agent's AWS provider. Even for a
default, the provider must name the login, service (`s3`) and region (`us-east-1`).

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
  destinations: [s3.us-east-1.amazonaws.com]
  bindings:
    - id: reports
      capabilities: [aws.call]
      sink: awsSigV4
      operation: reports.read
      allowedHosts: [s3.us-east-1.amazonaws.com]
      allowedMethods: [GET]
      allowedPaths: [{match: segmentPrefix, path: /example-bucket/reports}]
```

For Bedrock, grant the role `bedrock:InvokeModelWithResponseStream` on the inference profile and each model it routes to.

### Logins an agent picks

An agent can pick a login by name only with a `secret.use` permit. The names of a speaker's logins
show up in shared chat history, and a name can give away what it's for. See the example with
[two GitHub App installations](../examples/github-app/values.yaml).

In [`vm-login`](../examples/vm-login/), neither the agent nor its VM sees the Claude login, but
anyone allowed to run that agent's VM commands can spend it. Use a runner that reads
`x-dekopon-egress-push`.

## Message and mail agents

The files under [`gateway-control`](../examples/providers/gateway-control/) let an agent message its
running subagents and leave mail for others.

- Injected text can [start a subagent](../examples/catalog/skills/other-agents/SKILL.md#change-a-running-subagents-task) with any granted model mounted here. Models mount at `/` by default. To limit `reviewer` to a folder and its descendants, set `mount: false` on the model and `models: [reviewer]` on that folder. Only the gateway checks mounts, so keep Bedrock grants narrow.
- Injected text can steer the sender's running subagents, start turns as the sender from a
  background job, and redirect readers of mail.
- Without the `forbid` in `mail.cedar`, a sender can list and reach every mailbox.
- Anyone who shares a chat's history can resume a finished subagent under their own grants (under
  `paranoid`, only with the same grants), and it still knows what it read for earlier speakers, mail
  included. So grant `mail.read` only in direct messages.

## Each outbound request is checked again

A provider chooses its requests after it was authorized. So before the broker adds a login, it asks
Cedar once more, with the request in `context.request`. Only a `forbid` whose condition starts with
`when { context has request }` may look at it.

- List what's allowed, with `unless`. A test like `!=` can be dodged with a missing or oddly typed
  JSON field. A body the broker can't read arrives as plain text, so a test on its fields fails and
  the request is refused.
- `context.request.github` holds the owner and repository, in lowercase, that a request to GitHub
  names. It's absent when the request names none, as `/repositories/<id>` does. For GraphQL the
  names come from `variables`, which the query may ignore. A wrong or missing name leaves your other
  permits in effect, so refuse `/graphql` where the owner has to hold.
- The scope of the token itself is the last limit. Keep it narrow.

## Example

Pull-request comments must name `dekopon-agents` as owner:

```cedar
@id("comments-stay-in-dekopon-agents")
forbid(principal, action == Dekopon::Action::"gh.pull-request.comment", resource)
when { context has request }
unless { context.request has github && context.request.github.owner == "dekopon-agents" };
```
