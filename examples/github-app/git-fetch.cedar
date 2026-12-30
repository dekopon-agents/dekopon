@id("fetch-widgets")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"git.fetch",
       resource == Dekopon::Provider::"git")
when { context.via == "dekopon-gatewayd" && context.agent == "reader" };
