# Dekopon Helm chart

[Dekopon](https://github.com/dekopon-agents/dekopon) runs AI agents that never hold the logins they
use. This chart runs it as one pod with two users. The broker holds provider logins and the
gateway runs the chats.

```console
helm upgrade --install dekopon oci://ghcr.io/dekopon-agents/charts/dekopon \
  -n dekopon --create-namespace -f my-values.yaml
```

As installed, the gateway is off, and the broker starts with a probe provider and grants nothing.
The comments in `values.yaml` explain every setting, and [the deployment
guide](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md) covers the rest.

Don't split the two into separate pods: the broker knows each caller by the user ID on the other end
of a Unix socket.

If you pass `--wait`, pass a `--timeout` longer than `terminationGracePeriodSeconds` too. Helm's
default is five minutes, and the old gateway keeps answering until there is a pause.
