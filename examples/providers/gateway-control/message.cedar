@id("message-running-subagents")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"gateway-control.agent.message",
       resource == Dekopon::Provider::"gateway-control")
when { context.via == "gateway" && context.agent == "writer" };

@id("sign-subagent-message")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:control/assertion")
when { context.via == "gateway" && context.agent == "writer"
    && context.capability == "gateway-control.agent.message"
    && context.provider == "gateway-control" && context.sink == "httpBearer" };
