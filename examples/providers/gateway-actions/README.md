# Gateway actions

This Wasm provider describes actions that the gateway performs in the context
of the active turn. Broker authorization must succeed before the gateway
delivers a progress message. The provider itself makes no network calls.

Build the component with `./build.sh`. Register it with the broker and enable
the following capability:

```yaml
capabilities:
  gateway-actions:
    capabilities:
      gateway-actions.progress: {}
```

Scope a Cedar permit to the person and agent allowed to write progress and
to the desired chat surface:

```cedar
permit(
    principal == Dekopon::Principal::"alice",
    action == Dekopon::Action::"gateway-actions.progress",
    resource == Dekopon::Provider::"gateway-actions"
)
when {
    context.via == "dekopon-gatewayd"
    && context.agent == "assistant"
    && context has transport && context.transport == "slack"
    && context has conversation && context.conversation.id == "c01234567"
};
```

With that grant, `progress "Checking the sources" --eta 30` can share a script
with other commands. Without the provider and grant, the gateway will not send
a note. Automatic transport indicators are configured separately.
