# Dekopon

Dekopon runs AI agents on hardware you own and lets them act on real systems without holding the
keys. An agent answers in Slack, Discord, Telegram or WhatsApp, writes short bash-like scripts, and
reaches GitHub or any HTTP API through WebAssembly providers. A separate broker decides, for the
person asking, what each command may do, and only the broker holds credentials. A prompt injection
can still steer the model, but reaches only what the broker allows the person who asked.

Install on [Kubernetes](docs/deploy.md#kubernetes), the preferred deployment, or [on a
Mac](docs/deploy.md#mac) under [one account or two](docs/deploy.md#shapes).

**Status:** pre-1.0, with breaking changes between releases. It runs the maintainer's Raspberry Pi,
an integration and utility box for a few people, with no production-hardening claim. Both daemons
are Unix-only.

## Four ideas

**Credentials the agent never holds.** The model proposes through one script tool; a command word in
it is a request, not a process. `dekopon-brokerd`, a separate process, runs the
provider in a fresh Wasm sandbox, and after the provider builds an HTTP request the broker adds a
credential bound to that destination. The model, the script, the gateway and the provider never see
it, and the broker refuses a response that echoes it back. The endpoint does receive it, so trust
the hosts you bind a credential to. See the [design](docs/design.md).

**Two-layer authority.** Cedar decides who may act: the gateway attests which chat sender asked, and
only the broker maps that sender to a principal. Constraint sets the owner writes decide how far
(hosts, methods, request and byte ceilings, the credential), and no policy can widen them. Cedar
also checks each outbound request a provider makes. See [authorization](docs/authorization.md).

**The memory ladder.** Conversations replay from a journal through summaries written ahead of time,
and older turns keep their place between repacks, so consecutive prompts share a prefix and the
provider's prompt cache stays warm. The model can read any original back. Memory is prompt text and
never grants authority. See [memory](docs/memory.md).

**Keyless model access for outside VMs.** Coding agents such as `claude`, `pi` or `codex` in a
Firecracker VM reach models through the gateway's proxy, which injects the key and charges the
agent's token budget. The VM never holds a model key; the proxy trusts the jail that connects over
mTLS to say which VM it serves.

[Inspirations](docs/inspirations.md) compares these ideas to Haskell and GHC, with the limits of each comparison.

## Try it

You need a release on your `PATH`, from [Homebrew](#install) or an unpacked
[archive](https://github.com/dekopon-agents/dekopon/releases); this repository, at that release's tag;
Python 3; and an OpenRouter key. From the repository:

```console
python3 examples/native-readonly/render.py ~/dekopon-try
```

Run each in its own terminal, in order. The second hides the key you paste:

```console
dekopon-brokerd --config ~/dekopon-try/broker.yaml
echo 'OpenRouter key:' && read -rs OPENROUTER_API_KEY && export OPENROUTER_API_KEY && dekopon-gatewayd --config ~/dekopon-try/gatewayd.yaml
nc -U ~/dekopon-try/local.sock
```

Paste this into `nc` and leave it open until `HELLO` comes back:

```json
{"subject": "drn:tel:number::15550000001", "text": "shout hello"}
```

Then this, refused because `policies.cedar` and `broker.yaml` grant only `upper`:

```json
{"subject": "drn:tel:number::15550000001", "text": "run `probe reverse --text hello` and quote what it prints"}
```

## Install

Kubernetes, preferred:

```console
helm upgrade --install dekopon oci://ghcr.io/dekopon-agents/charts/dekopon \
  -n dekopon --create-namespace -f my-values.yaml
```

A Mac, for people moving from OpenClaw or Hermes ([walkthrough](https://dekopon-agents.github.io/deploy/mac/)):

```console
brew install dekopon-agents/tap/dekopon
brew pin dekopon
```

[Release archives](https://github.com/dekopon-agents/dekopon/releases) cover Apple silicon and Linux
on ARM64 and x86-64. [Deploy](docs/deploy.md) covers configuration, accounts, credentials, the Slack
app and upgrades for both paths.
Neither the archives nor the formula include providers; each comes from its own release.

## Contributing

[`CONTRIBUTING.md`](CONTRIBUTING.md) and [development](docs/development.md) cover changes;
[`SECURITY.md`](SECURITY.md) covers reporting a vulnerability; the [Code of
Conduct](CODE_OF_CONDUCT.md) applies everywhere. Dekopon is licensed under [MIT](LICENSE-MIT) or
[Apache-2.0](LICENSE-APACHE), at your option.
