# dekopon-gatewayd

The gateway runs [Dekopon](https://github.com/dekopon-agents/dekopon) chats and models and holds
their tokens and keys. Start `dekopon-brokerd` first. It authorizes provider calls and holds the
logins your agents use for them.

Prepare the [gateway settings](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md)
and run

```console
dekopon-gatewayd check gatewayd.yaml
dekopon-gatewayd --config gatewayd.yaml
```
