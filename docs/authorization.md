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
wakes.

The broker rejects undeclared principals, groups and secrets. The gateway owns the catalog,
so a misspelled agent loads and matches nothing.

## Subjects, attestation and principals

The broker checks the gateway's Unix peer UID. The gateway attests to sender, agent and chat.
Its grant must cover every subject form. The [subject map](../crates/dekopon-brokerd/src/config.rs)
must match at least one and resolve all matches to one principal.

Pin the gateway (`context.via`) and agent (`context.agent`) so a second gateway or agent inherits
nothing. Every action requires both. A direct peer lacks `via` and fails Cedar's schema check.

A channel subject may map to a principal of kind `space`. Then each decision in that channel must
allow both the person and the space, and a wake created in the space runs as the space alone.

## `agent.prompt`

Driving an agent is its own statement: action `Dekopon::Action::"agent.prompt"` on resource
`Dekopon::Agent::"<id>"`. The broker checks it on every attested request, so a sender the owner
never allowed is refused before the gateway calls a model. Capabilities imply no session, and a
session no capabilities.

## Conversation attributes

Policy sees where a message arrived as `context.conversation`
([schema](../crates/dekopon-policy/src/lib.rs)): `kind`, `container`, `id` and `thread`. `container`
and `thread` are optional, so a policy that reads either guards with `has` or fails to load. Each
transport fills them:

| Transport | `container` | `id` | `thread` |
|---|---|---|---|
| [Slack](../crates/dekopon-gatewayd/src/transport/slack.rs) | team | channel | thread root timestamp (a top-level message is its own root); none in classic DMs |
| [Discord](../crates/dekopon-gatewayd/src/transport/discord.rs) | guild; none in a DM | channel or thread parent | the thread's channel id |
| [Telegram](../crates/dekopon-gatewayd/src/transport/telegram.rs) | none | chat | topic |
| [WhatsApp](../crates/dekopon-gatewayd/src/transport/whatsapp.rs) | `waba_id:phone_number_id` | sender | none |
| [GitHub](../crates/dekopon-gatewayd/src/transport/github.rs) | owner | `owner.repo` | issue, pull request or discussion number, else [`repository`](../crates/dekopon-core/src/github.rs) |
| [Fauxlack](../crates/dekopon-gatewayd/src/transport/fauxlack.rs) | server | channel | thread |
| [local](../crates/dekopon-gatewayd/src/transport/local.rs) | the caller's; default none | the caller's; default `dev` | none ([validated](../crates/dekopon-broker-protocol/src/conversation.rs)) |

This `forbid` limits pull-request comments to one Slack thread:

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

A timestamp is unique only within a channel, so the fence pins the channel too. It
fences that capability only, not the agent's Slack replies.

## Limit reads to the current thread

In a fresh checkout's `examples/thread-reader`, check [broker.yaml](../examples/thread-reader/broker.yaml)
and [policies.cedar](../examples/thread-reader/policies.cedar). Install the
[example map](../examples/thread-reader/secret-map.yaml.example) to check bindings.

```sh
install -m 600 secret-map.yaml.example secret-map.yaml
dekopon-brokerd check broker.yaml
```

Replace the UID, Slack IDs and paths before deployment. Use one workspace's credentials.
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

Replace broader permits with `:read-only`.

## `secret.use` and public DRNs

An agent holds only the credentials its config lists, so a broad Cedar permit can't lend it
another's account. The broker's own `secret.use` permit covers listed defaults alone.

List one default per host. A host none binds is refused, so a missing login never becomes an
anonymous request. Where none is needed, list a secret-map entry with `sink: none` and no `source`.

As `reader`, append `--bearer drn:secret:slack/archive`. A pick requires an owner grant
(`reader-may-select-archive`) and a binding. An open default always goes first; with none open, the
only open pick goes without being named.
Refusals conceal which unlisted names exist, but a public DRN can reveal its purpose. `--help` lists
the speaker's own logins, and a shared chat keeps that list for everyone in it.

Custom key header:

```yaml
- id: search
  capabilities: [search.web]
  sink: httpHeader
  header: X-Subscription-Token
```

For two GitHub organizations, install the app in each and create one `githubApp` entry per
installation. Both reach one host, so list one as the default and the other under `pick`. While the
default is open to the person, select the pick with `--secret`
([GitHub provider README](https://github.com/dekopon-agents/dekopon-provider-gh#readme)).

## Message and mail agents

Constrain each capability, bind it to the control signing key
([message](../examples/providers/gateway-control/message-binding.yaml),
[mail](../examples/providers/gateway-control/mail-bindings.yaml)) and adapt the permits
([message](../examples/providers/gateway-control/message.cedar),
[mail](../examples/providers/gateway-control/mail.cedar)).
Injected text can redirect every running subagent of that person's job in this conversation, start
a turn there as that person from a background job's subagent, and redirect any agent reading mail,
within existing grants. Without the example `forbid`, senders list and reach every mailbox.
A shared chat keeps what an agent reads there, mail included, for the next person's turn, so grant
`mail.read` in direct messages only.

## Give one agent's VMs a login

[`examples/vm-login`](../examples/vm-login/) is the whole configuration, with a made-up token: only
`builder`'s VMs use the Claude login. The broker sends it to vm-runner in `x-dekopon-egress-push`,
so the runner must be a version that reads that header. The agent and the VM never see the token,
but anyone allowed to run `builder`'s VM commands can spend it.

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

Fence every mail capability on `context.request.mail.to` ([example](../examples/mail-server/policies.cedar)).
After a grant is removed, a mail server that allows a minute of clock skew still accepts the last
signed token for about 75 seconds.

Upstream token scope bounds effects.

## Example

Alice may drive `reviewer`, whose pull-request comments must name `dekopon-agents` as owner:

```cedar
@id("alice-may-prompt-reviewer")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"reviewer")
when { context.via == "dekopon-gatewayd" };

@id("reviewer-reads-and-comments")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"gh.pull-request.read",
                  Dekopon::Action::"gh.pull-request.comment"],
       resource == Dekopon::Provider::"gh")
when { context.via == "dekopon-gatewayd" && context.agent == "reviewer" };

@id("comments-stay-in-dekopon-agents")
forbid(principal, action == Dekopon::Action::"gh.pull-request.comment", resource)
when { context has request }
unless { context.request has github && context.request.github.owner == "dekopon-agents" };
```
