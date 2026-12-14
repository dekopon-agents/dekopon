@id("alice-prompts-readers")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource)
when { context.via == "dekopon-gatewayd"
    && [Dekopon::Agent::"reader", Dekopon::Agent::"archivist"].contains(resource) };

@id("thread-reads")
permit(principal == Dekopon::Principal::"alice",
       action in Dekopon::Action::"http-probe:read-only",
       resource == Dekopon::Provider::"http-probe")
when { context.via == "dekopon-gatewayd"
    && ["reader", "archivist"].contains(context.agent)
    && context has transportKind && context.transportKind == "slack"
    && context has conversation && context.conversation has container
    && context.conversation.container == "t0123abcd" };

@id("reader-may-select-archive")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:slack/archive")
when { context.via == "dekopon-gatewayd" && context.agent == "reader"
    && context.capability == "http-probe.fetch"
    && context.provider == "http-probe" && context.sink == "httpBearer"
    && context.selection == "proposed" };
