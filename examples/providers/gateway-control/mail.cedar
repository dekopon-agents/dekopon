@id("read-own-mail")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"mail.list", Dekopon::Action::"mail.read",
                  Dekopon::Action::"mail.who"],
       resource == Dekopon::Provider::"mail")
when { context.via == "dekopon-gatewayd" && ["planner", "reviewer"].contains(context.agent)
    && context has conversation && context.conversation.kind == "directMessage" };

@id("planner-sends-mail")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"mail.send", Dekopon::Action::"mail.send-across"],
       resource == Dekopon::Provider::"mail")
when { context.via == "dekopon-gatewayd" && context.agent == "planner" };

@id("mail-goes-to-these-readers")
forbid(principal,
       action in [Dekopon::Action::"mail.send", Dekopon::Action::"mail.send-across"],
       resource)
when { context has request }
unless { ["/v1/mail/send/reviewer", "/v1/mail/send-across/reviewer@bob"]
    .contains(context.request.url.path) };

@id("sign-mail")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:control/assertion")
when { context.via == "dekopon-gatewayd" && ["planner", "reviewer"].contains(context.agent)
    && ["mail.list", "mail.read", "mail.who", "mail.send", "mail.send-across"].contains(context.capability)
    && context.provider == "mail" && context.sink == "httpBearer" };
