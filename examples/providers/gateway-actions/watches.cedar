// GitHub watches stay on these two repositories, whoever asks. Write names in lowercase.
@id("watch-two-repositories")
forbid(
    principal,
    action in [Dekopon::Action::"gateway-actions.subscribe",
               Dekopon::Action::"gateway-actions.follow",
               Dekopon::Action::"gateway-actions.follow-comments",
               Dekopon::Action::"gateway-actions.deliver-wake"],
    resource
)
when {
    context has event
    && !(context.event.source == "github" && context.event.owner == "acme"
         && ["widget", "tools"].contains(context.event.repo))
};

// Alice may watch pull requests from one channel. A channel mapped to a principal of its own needs
// the same permit for that principal.
@id("widget-watches")
permit(
    principal == Dekopon::Principal::"alice",
    action in [Dekopon::Action::"gateway-actions.subscribe",
               Dekopon::Action::"gateway-actions.deliver-wake"],
    resource == Dekopon::Provider::"gateway-actions"
)
when {
    context.via == "dekopon-gatewayd"
    && context.agent == "assistant"
    && context has transport && context.transport == "slack"
    && context has conversation && context.conversation.id == "c01234567"
};

// Comments on one pull request reach the agent in one channel, and Alice's start a turn there.
@id("widget-comments")
permit(
    principal,
    action == Dekopon::Action::"gateway-actions.follow-comments",
    resource == Dekopon::Provider::"gateway-actions"
)
when {
    context.via == "dekopon-gatewayd"
    && context.agent == "assistant"
    && context has transport && context.transport == "slack"
    && context has conversation && context.conversation.id == "c01234567"
    && context has event && context.event.owner == "acme"
    && context.event.repo == "widget" && context.event has number && context.event.number == 17
};

@id("widget-writer")
permit(
    principal == Dekopon::Principal::"alice",
    action == Dekopon::Action::"agent.prompt",
    resource == Dekopon::Agent::"assistant"
)
when {
    context.via == "dekopon-gatewayd"
    && context.agent == "assistant"
    && context has transport && context.transport == "slack"
    && context has conversation && context.conversation.id == "c01234567"
    && context has comment && context.comment.owner == "acme"
    && context.comment.repo == "widget" && context.comment.number == 17
};

// Checks and digests hold the grants of whoever set them up, writes included. This leaves them only
// what's listed: add the reads they need. They still need their own permits.
@id("checks-run-only-these")
forbid(principal, action, resource)
when { context has startedBy && context.startedBy == "probe" }
unless {
    action in [Dekopon::Action::"gateway-actions.check-watch",
               Dekopon::Action::"gateway-actions.deliver-wake",
               Dekopon::Action::"agent.prompt",
               Dekopon::Action::"secret.use"]
};
