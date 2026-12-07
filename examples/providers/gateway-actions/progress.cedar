// This example grants one person progress in one agent and parent channel.
@id("alice-chat-progress")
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
