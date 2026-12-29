# Security model

## Trust boundaries

Trust the owner's broker configuration, Cedar policy, constraint sets, private secret map,
peer-UID mapping, pinned providers and telemetry store. Treat all model input and output as
untrusted. Catalog instructions and skills grant nothing and must contain no secrets.

Identity comes from the kernel's peer UID and, through an attestor grant, the chat service.
See [authorization](authorization.md).

## Current local process boundary

The [chart](../charts/dekopon/values.yaml) separates daemon UIDs. The shared IPC group can
connect but only the broker can replace its socket. Both peers verify live UIDs and the
gateway checks socket ownership. Group membership grants reachability alone.

Each UID is one trust domain. Broker processes hold every provider credential. Gateway
processes hold chat and model keys, history and journals, and can attest for every subject
their grant covers. Narrow it to the workspaces served. Under one UID, attestation gives
attribution without isolation.

## What each process holds

[Test logins passed to a VM](#test-logins) are the exception.

| Process | Holds | Never holds |
|---|---|---|
| `dekopon-gatewayd` | chat tokens, model keys, conversation history and journals, the model proxy's TLS key | provider credentials, policy, constraint sets |
| `dekopon-brokerd` | policy, constraint sets, peer and principal maps, provider credentials and the secret map, provider storage | the gateway's model keys, a model loop, chat tokens unless the owner also binds one as a provider credential |
| A Wasm provider | its input, in a fresh store per invocation | a credential: the host injects it after the request passes its checks |
| The model | prompts and command output | a credential or any authority |
| A VM behind the model proxy | its own work | a model key |

## Endpoint trust

The [HTTP host](../crates/dekopon-http-host/src/lib.rs) checks the destination against the
credential binding, rejects provider-supplied authorization and refuses raw credential echoes.
Plaintext HTTP reaches only loopback and [listed hosts](../crates/dekopon-brokerd/src/config.rs).

Trust the endpoint. It can log your token or return it re-encoded to the model. Basic authentication
sends the password. Give each credential the narrowest upstream scope.

### Test logins

Put `drn:secret:shop/login/*` on a `signedJwt` login and in the agent’s `pick` list.
Omit `claims`. Optionally set `menu: /.well-known/logins` in the source to advertise roles in help.
For a VM, request `drn:secret:shop/login/supplier@https://a.site.example`. Exact entries
win and keep their fixed claims.

For one request without a VM, set `aud: "https://*.site.example"`. Add `"*.site.example"` to
`destinations` and to `allowedHosts` on both the curl grant and its `httpBearer` binding.
Limit that binding to `GET /whoami`. Give the menu its own `sink: none` default.

```sh
curl https://a.site.example/.well-known/logins
curl --oauth2-bearer drn:secret:shop/login/supplier https://a.site.example/whoami
```

Trust every site in the grant. A prompt can choose any of them to receive a fresh token for
that site under the speaker’s grants. Redirects get none.

Sites verify the signature and claims together and define roles. Families omit `org` and `email`.

| Claim | Binding |
|---|---|
| `iss` | Broker issuer |
| `iat`, `exp`, `jti` | Issue time, expiry, fresh identifier |
| `aud` | One requested site |
| `sub` | `drn:principal:NAME` |
| `act.sub` | `drn:agent:NAME` |
| `role` | Entire suffix, e.g. `supplier` or `staff/admin` |

Every secret belongs to each slash prefix. Equality stays exact. These rules cover
future roles except the entire staff branch.

```cedar
@id("shop")
permit(principal == Dekopon::Principal::"alice", action == Dekopon::Action::"secret.use",
       resource in Dekopon::Secret::"drn:secret:shop/login")
when { context.agent == "builder" };
@id("staff")
forbid(principal, action == Dekopon::Action::"secret.use",
       resource in Dekopon::Secret::"drn:secret:shop/login/staff");
```

Tokens last at most five minutes. The broker and host exclude them from proposals, refusals,
logs, traces, provider memory and boot replies. Guests can print them. Later output, job
results and artifacts reach the model without a search for logins.

## Prompt injection

Dekopon neither detects injection nor makes models trustworthy. The broker checks each
proposal against the person’s and agent’s grants. Text cannot change constraint sets.
Injected text can use any permitted role. Separate private reads from public writes
by agent or fence writes with a request `forbid`. In mapped channels scripts can use any
current participant’s handle, so one participant can steer another’s grants.

Watch checks, digests and their jobs can use the scheduler’s grants, including writes.
In mapped channels they run as the space.
To restrict their commands, define a group in the broker config and add this Cedar rule.
Prompt and credential checks still need their own permits.

```yaml
actionGroups:
  ops:checks: [gateway-actions.check-watch, gateway-actions.deliver-wake, gh.issue.list]
```

```cedar
@id("probe-commands")
forbid(principal, action, resource)
when { context has startedBy && context.startedBy == "probe" }
unless {
    action in Dekopon::Action::"ops:checks" ||
    action == Dekopon::Action::"agent.prompt" ||
    action == Dekopon::Action::"secret.use"
};
```

## Conversation memory as a trust surface

[Memory](memory.md) extends how long inputs persist and who can recall them.

- **Time.** One-shot inputs expire with the session. A window, idle timeout or retention limit ends
  history. Agent storage spans people and sessions. Instance storage spans one person's transports
  and sessions with that agent.
- **Audience.** The [replay audience](memory.md#who-the-history-replays-to) can read earlier
  tool arguments, results and files. Fresh calls use the current speaker’s authority.
  Workspace files can follow a group DM move.
- **Revocation.** Shared Slack rooms and relaxed journals retain history and files across grant
  changes. Grant-scoped replay compares capability names, so tighter constraints alone preserve
  earlier results. Transcripts and telemetry keep their own copies.
- **Residence.** The gateway UID owns resident history and 0600 journal files. Any process under
  that UID can read them.

## Signed downloads

GitHub serves Actions job logs through a 302 to a signed storage URL, itself a bearer credential. A
capability whose constraint set enables signed downloads may follow that one hop. The API request
gets the usual checks. The storage request goes only to GitHub's compiled storage host families,
carries no credential, inherited header or `traceparent`, and its URL stays inside the native host
and out of traces. Any other redirect is returned unfollowed, with its query redacted.

Redaction replaces the signature and every long query value
(`crates/dekopon-http-host/src/signed_download.rs`). A shorter parameter that an unfollowed redirect
echoes into its body passes through.

## The guest model proxy trusts the jail to name its VM

The proxy accepts only a client certificate that chains to the configured CA and carries the
configured jail identity as a URI SAN. It then believes the VM subject the jail sends in a header.
The certificate identifies the jail, not a VM, so a guest that escapes into the jail process can
name any configured subject and spend that agent's token budget on that agent's models. That's
accepted: an escape already owns the jail.

The escape doesn't get the model key: the gateway injects it per request and forwards from the guest
only the body and three named headers. It gets no broker authority and reaches no provider. The
guest's body otherwise passes through as sent, so a VM can use your key for anything the upstream
API offers on a granted model.

## Threat-model limits

- Dekopon isn't production-hardened and has no multi-tenant transport. Per-agent credentials don't
  give each organization its own OS identity.
- A compromised gateway speaks for every subject inside its attestor namespaces.
- A GitHub name mapping follows the name to any later repository under it; only `repo-id` is
  stable.
- The provider lock pins bytes by digest. A digest proves identity, not publisher, and there's no
  provenance check or revocation.
- Wasmtime bounds memory, fuel and time per invocation; it isn't claimed as a production sandbox.
- Dependency or compiler compromise, side channels, and denial of service from model endpoints or
  component compilation are out of scope.
- Runner logins require helper attestation. Runner-session isolation is out of scope.
- Gateway controls identify the calling principal and agent. During an outage, each daemon
  trusts its last key list. Revocation waits until it fetches a list without the key.
- Agent inspection exposes deployment-wide `config` paths. Rendering can change Git blob IDs.
- Audit lives in the trace and dies with the exporter ([trace as audit](design.md#trace-as-audit)).
- Whoever reads the telemetry store reads every conversation.
- Whoever holds a `secret link` can set that one key, once; a proxy ending its TLS sees the key.
- Gateway history in memory can reach swap and core dumps; the daemon controls neither.
- A grant change never resets provider storage: a call the broker still authorizes finds what was
  stored before it.
- A GitHub issue template can apply labels for an outsider, so never permit on a label. Logins are
  chosen by their owners; trust the numeric actor ID.
- A GitHub webhook delivery carries no signed timestamp, so a captured delivery can be replayed.
- Cedar governs provider effects. Ordinary replies, reactions and downloads bypass Cedar.
- Agents sharing a provider account act as the same upstream user.
- A fine-grained GitHub token limited to selected repositories still reads every public repository.
- Everyone in a channel can read replies. With the service's post grant, injected text can prompt
  an immediate message with queued files in that conversation. Slack posts separately.
  WhatsApp can refuse 24 hours after the person's last message or fail after acceptance.
- A ChatGPT subscription credential calls an undocumented backend; the OpenAI API's retention terms
  don't cover it.
