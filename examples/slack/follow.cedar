// Replace the principal, agent, transport, workspace and parent channel IDs.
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
