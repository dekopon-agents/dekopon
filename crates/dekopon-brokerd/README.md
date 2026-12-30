# dekopon-brokerd

The broker is the privileged half of [Dekopon](https://github.com/dekopon-agents/dekopon). It
checks each socket peer's user ID, asks Cedar who may act and runs Wasm providers within your
constraint sets. It adds logins to requests without showing them to agents or providers.

Any process running under a user ID you map in `identities` can act as that principal.
[Give the broker its own user](https://github.com/dekopon-agents/dekopon/blob/main/docs/design.md)
or everything running as you can use its logins.

Follow the [deployment guide](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md)
to prepare the settings. For options see `dekopon-brokerd --help`. To check and start the broker, run

```console
dekopon-brokerd check --materialized broker.yaml
dekopon-brokerd --config broker.yaml
```
