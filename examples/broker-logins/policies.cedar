@id("alice-prompts-reader")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"reader")
when { context.via == "dekopon-gatewayd" && context.agent == "reader" };

@id("alice-searches-docs")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"backstage.search",
       resource == Dekopon::Provider::"backstage")
when { context.via == "dekopon-gatewayd" && context.agent == "reader" };

@id("alice-uses-bound-endpoints")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe")
when { context.via == "dekopon-gatewayd" && context.agent == "reader" };
