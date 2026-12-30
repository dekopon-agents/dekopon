# Security model

What Dekopon trusts, and what it leaves to you.

## Trust boundaries

Dekopon trusts its owner's files: the broker's settings, Cedar policy, constraint sets, secret map,
the user IDs it maps, the providers you pinned and the telemetry store. It trusts nothing a model
reads or writes. An agent's instructions and skills grant nothing, and shouldn't hold secrets,
because the model can repeat them.

Who is speaking comes from the kernel (the user ID at the other end of the socket) and from the chat
service, never from text.

## Current local process boundary

Each user ID is one trust domain. Run the two daemons as separate users, and the gateway, with its
chat tokens, model keys and history, can't read a provider's login or change the policy. Under one
user nothing is separated.

A gateway that's been broken into can speak for every sender its `attestor` grant covers. Narrow the
grant to the workspaces you serve.

## Endpoint trust

Trust every host you bind a login to. It receives the login, can log it, and can send it back in an
encoding that the broker's check for a copy misses. Give each login the narrowest scope the service
offers.

### Test logins

A `signedJwt` login named `drn:secret:shop/login/*` signs a fresh token for any role on your own
test sites. `drn:secret:shop/login/supplier@https://a.site.example` hands a VM one for the role
`supplier` on that site. With `aud: "https://*.site.example"` in its source, the broker can add one
to a single request instead.

- **The site is the check.** It must verify the signature and the claims together: `iss`, `aud`,
  `exp`, `sub` (the person), `act.sub` (the agent) and `role`.
- **Trust every site in the grant.** A prompt can pick any of them to receive a token under the
  speaker's grants.
- **Inside a VM the token can be read.** Anything there can print it, for the five minutes it lasts
  at most, and nothing searches later output for it.
- **A permit on a prefix covers roles added later.** Keep staff out with a rule of its own:

  ```cedar
  @id("staff")
  forbid(principal, action == Dekopon::Action::"secret.use",
         resource in Dekopon::Secret::"drn:secret:shop/login/staff");
  ```

## Prompt injection

Dekopon doesn't detect injection, and injected text can use everything the person and the agent are
granted. Size the grants for the worst text the agent could read. Don't give one agent both private
reads and a way to write in public, or limit what it writes with a [`forbid` on the
request](authorization.md#each-outbound-request-is-checked-again).

- In a channel mapped to a principal of its own, a script can act for anyone taking part, so one
  person's words can steer another's grants.
- Watches, digests and the jobs they start run with nobody there, and can use every grant of the
  person who set them up, writes included. In a mapped channel they run as the channel. The last
  rule in [`watches.cedar`](../examples/providers/gateway-actions/watches.cedar) limits checks and
  digests to a list. The turn that a reminder or watch starts, and its jobs, need rules of their
  own, on `startedBy` `wake` and `job`.
- Ordinary replies, reactions and downloads don't pass through Cedar. Text can prompt the agent to
  post at once, with files attached, in that conversation.

## Conversation memory as a trust surface

[Memory](memory.md) makes text last longer and reach more people than the message it came in.

- **Everybody who shares a history** can read earlier tool arguments, results and files in it,
  whoever's grants fetched them. That includes what an agent read from its own storage in a channel.
- **Taking a grant away** stops the next call, not what's already in the history. Even `paranoid`
  leaves shared Slack threads as they are, and elsewhere compares only the names of what somebody
  may call, so tighter limits on the same command leave older results visible. Provider storage
  isn't reset either.
- **What a provider stores per agent** is shared by everyone who uses that agent. Instance storage
  follows one person across transports with that agent.
- **A chat without kept history** (`oneShot`) still keeps its attachments until they've been idle
  for an hour, for later turns too.
- **It's all unencrypted,** in files only the gateway's user can read, and can also reach swap and
  core dumps.

## Signed downloads

GitHub hands out Actions logs through a redirect to a signed address, which is itself a login. A
grant can let the broker follow that one redirect: it goes only to GitHub's own storage hosts,
without your login, and the address stays out of traces. A redirect to anywhere else is refused.
Outside such a grant, the provider gets a redirect's address without its query, but a short value
that the body repeats gets through.

## The guest model proxy trusts the jail to name its VM

The proxy's certificate identifies the jail, not the VM in it. So a guest that escapes into the jail
can name any VM you configured, and spend that agent's budget on that agent's models. That's
accepted: an escape already owns the jail. It gets neither the model key nor any authority at the
broker.

Dekopon sets the model and turns off storage for Codex. Inherited models also get the configured
effort and, for OpenRouter chat, generation, routing and cache settings. The rest of the body goes
through as sent, so a VM can use your key for anything the vendor offers on a model you granted.

## Threat-model limits

- Dekopon isn't hardened for production.
- Share one deployment only with people you trust. Grants and logins keep groups apart, but a gateway
  break-in exposes every group's chats and a broker break-in exposes every group's provider logins.
  Otherwise, reading another group's chat or using its login without permission is a bug.
- Rate-limit each public webhook address upstream. A flood can block GitHub or WhatsApp deliveries
  there. One message that stops Dekopon for everybody is a bug.
- A provider is pinned by digest, which proves which bytes run, not who made them. There's no check
  of origin and no way to revoke one.
- Wasmtime bounds a provider's memory, fuel and time. It isn't claimed to be a production sandbox. A
  compromised dependency or compiler, side channels, and a slow model endpoint or component are out
  of scope.
- The audit is the trace, and [can have gaps](design.md#trace-as-audit).
- While its key list can't be fetched, each daemon trusts the last one it had. A control key you
  revoke keeps working until then.
- Whoever has a `secret link` can set that one key, once. A proxy that ends its TLS sees the key.
- An agent allowed to inspect its settings sees the `config` paths of the whole deployment.
  Rendering can change Git blob IDs.
- A mapping by GitHub repository name follows the name to whatever repository has it next. Only
  `repo-id` stays with one.
- Never permit on a GitHub label: an issue template can apply one for an outsider. Logins change
  hands too, so trust the numeric ID.
- GitHub doesn't sign a time into its webhooks, so a captured delivery can be sent again.
- A fine-grained GitHub token for selected repositories still reads every public one.
- Agents that share a login act as the same account.
- WhatsApp can refuse a message 24 hours after the person's last one, or accept it and fail later.
- A ChatGPT subscription login calls an undocumented service. The OpenAI API's terms on keeping data
  don't cover it.
