@id("read-subagent-logs")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"gateway-control.agent.logs",
       resource == Dekopon::Provider::"gateway-control")
when { context.via == "dekopon-gatewayd" && context.agent == "writer" };

@id("sign-subagent-logs")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:control/assertion")
when { context.via == "dekopon-gatewayd" && context.agent == "writer"
    && context.capability == "gateway-control.agent.logs"
    && context.provider == "gateway-control" && context.sink == "httpBearer" };
