# Dekopon

Dekopon runs AI agents on hardware you own and lets them act on real systems without handing them
the keys. An agent answers in Slack, Discord, Telegram or WhatsApp, and can start work when
something happens on GitHub. It works by writing short bash-like scripts, and what reaches GitHub,
AWS or any HTTP API from them is a provider: a sandboxed WebAssembly component.

A separate process, the broker, holds the logins for those services. It checks every call to a
provider against what you granted, and adds the login to a request only after the provider has built
it. Prompt injection can still steer the model, but no further than your grants reach.

Install it on [Kubernetes](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md#kubernetes), the preferred deployment, or [on a
Mac](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md#mac), under [one account or two](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md#shapes).

**Status:** pre-1.0, with breaking changes between releases. It runs on the maintainer's Raspberry
Pi for a few people, and isn't hardened for production. It needs Linux or macOS.

## Four ideas

- **Credentials the agent never holds.** No model, script or provider sees a login the broker uses,
  and neither does the gateway, which runs the chats and the models. The service it's for does, so
  bind a login only to hosts you trust. ([design](https://github.com/dekopon-agents/dekopon/blob/main/docs/design.md))
- **Two layers of authority.** Cedar policies decide who may act. The limits you write for each
  command decide how far, and no policy can widen them. ([authorization](https://github.com/dekopon-agents/dekopon/blob/main/docs/authorization.md))
- **The memory ladder.** Older turns can replay as summaries written ahead of time and keep their
  place, so the model vendor can reuse a cached prompt prefix. Memory never grants authority.
  ([memory](https://github.com/dekopon-agents/dekopon/blob/main/docs/memory.md))
- **Models for outside VMs, without a key.** Coding agents in a Firecracker VM reach models through
  the gateway, which adds the key and charges agent and model budgets.
  ([design](https://github.com/dekopon-agents/dekopon/blob/main/docs/design.md#keyless-model-access-for-outside-vms))

[Inspirations](https://github.com/dekopon-agents/dekopon/blob/main/docs/inspirations.md) compares them to Haskell and GHC.

## Try it

You need a [release](#install) on your `PATH`, Python 3 and an OpenRouter key. Get this repository
at the release's tag, and let it write a small setup into a new folder:

```console
git clone --branch "v$(dekopon-gatewayd --version | awk '{print $NF}')" https://github.com/dekopon-agents/dekopon
cd dekopon
python3 examples/native-readonly/render.py ~/dekopon-try
```

Then run one command in each of three terminals, in this order. The second asks for your key without
showing it. The third writes as Alice in a pretend chat, and prints `HELLO`:

```console
dekopon-brokerd --config ~/dekopon-try/broker.yaml
echo 'OpenRouter key:' && OPENROUTER_API_KEY="$(read -rs key && printf %s "$key")" dekopon-gatewayd --config ~/dekopon-try/gatewayd.yaml
dekopon-gatewayd fauxlack post --from alice --in dalice 'shout hello'
```

Now ask for something you didn't grant. The setup allows only `upper`, so the broker refuses this:

```console
dekopon-gatewayd fauxlack post --from alice --in dalice 'run `probe reverse --text hello` and quote what it prints'
```

Next, [give it a login](https://github.com/dekopon-agents/dekopon/blob/main/docs/authorization.md#give-one-agent-a-login).

## Install

On Kubernetes, which is preferred, with your settings in `my-values.yaml`:

```console
helm upgrade --install dekopon oci://ghcr.io/dekopon-agents/charts/dekopon \
  -n dekopon --create-namespace -f my-values.yaml
```

On a Mac, for people moving from OpenClaw or Hermes
([walkthrough](https://dekopon-agents.github.io/deploy/mac/)):

```console
brew install dekopon-agents/tap/dekopon
brew pin dekopon
```

[Release archives](https://github.com/dekopon-agents/dekopon/releases) cover Apple silicon and Linux
on ARM64 and x86-64. Neither they nor the formula include providers. For `gateway-actions` or
`gateway-control`, look up `ghcr.io/dekopon-agents/provider-<name>:<version>` using the Dekopon
release tag without the leading `v` as `<version>`, then
[pin the manifest digest](https://dekopon-agents.github.io/providers/ship/#install).
Other providers come from their own repositories' releases.
[Deploy](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md) covers accounts,
the Slack app, alerts and upgrades.

## Contributing

[`CONTRIBUTING.md`](https://github.com/dekopon-agents/dekopon/blob/main/CONTRIBUTING.md) and [development](https://github.com/dekopon-agents/dekopon/blob/main/docs/development.md) cover changes, and
[`SECURITY.md`](https://github.com/dekopon-agents/dekopon/blob/main/SECURITY.md) covers reporting a vulnerability. The [Code of
Conduct](https://github.com/dekopon-agents/dekopon/blob/main/CODE_OF_CONDUCT.md) applies everywhere. Dekopon is licensed under [MIT](https://github.com/dekopon-agents/dekopon/blob/main/LICENSE-MIT) or
[Apache-2.0](https://github.com/dekopon-agents/dekopon/blob/main/LICENSE-APACHE), at your option.
