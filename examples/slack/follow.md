# Authorize follow in a Slack thread

Follow lets an agent choose whether to receive later unmentioned messages.
An authorized `follow stay` starts the invitation and an authorized
`follow leave` ends it. A mention does not start an invitation by itself.

Install the published `dekopon-provider-follow` component through the broker's
provider set. Register both actions in the broker configuration:

```yaml
capabilities:
  dekopon-provider-follow:
    capabilities:
      dekopon-provider-follow.stay: {}
      dekopon-provider-follow.leave: {}
```

Grant the actions for the intended person, agent, workspace and channel.
Substitute the example identifiers with your registered principal and actual
Slack IDs. This example allows follow only in a thread, and uses the parent
channel ID in the Cedar conversation id:

```cedar
@id("alice-may-follow-review-threads")
permit(
    principal == Dekopon::Principal::"alice",
    action in [Dekopon::Action::"dekopon-provider-follow.stay",
               Dekopon::Action::"dekopon-provider-follow.leave"],
    resource == Dekopon::Provider::"dekopon-provider-follow"
)
when {
    context.via == "dekopon-gatewayd"
    && context.agent == "assistant"
    && context has transport && context.transport == "slack"
    && context has conversation
    && context.conversation.kind == "thread"
    && context.conversation has container
    && context.conversation.container == "t01234567"
    && context.conversation.id == "c01234567"
    && context.conversation has thread
};
```

Use a Slack app with thread message events and a gateway journal. The agent also
needs its ordinary `agent.prompt` permission. The provider defines the actions
and Cedar determines who may use them and where. This example is opt-in and
does not grant access when copied without the matching identity and route.
