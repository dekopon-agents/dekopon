// A mail server takes mail for anyone, and every request to it posts to the same path with the
// same login, so each capability below needs its own fence: without `lookups-send-no-mail`, a
// send could go out under `mail.list`. A mail the broker can't read as one plain mail to one
// person has the recipient "opaque", which no address here matches.

@id("planner-reads-its-mail")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"mail.who", Dekopon::Action::"mail.list",
                  Dekopon::Action::"mail.read"],
       resource == Dekopon::Provider::"mail")
when { context.via == "dekopon-gatewayd" && context.agent == "planner" };

@id("planner-sends-mail")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"mail.send", Dekopon::Action::"mail.send-across"],
       resource == Dekopon::Provider::"mail")
when { context.via == "dekopon-gatewayd" && context.agent == "planner" };

@id("lookups-send-no-mail")
forbid(principal,
       action in [Dekopon::Action::"mail.who", Dekopon::Action::"mail.list",
                  Dekopon::Action::"mail.read"],
       resource)
when { context has request }
when { context.request has mail };

@id("mail-stays-with-its-person")
forbid(principal, action == Dekopon::Action::"mail.send", resource)
when { context has request }
when { context.request has mail }
unless { principal == Dekopon::Principal::"alice"
         && context.request.mail.to like "*@alice.agents.example.test" };

@id("mail-crosses-to-named-pairs")
forbid(principal, action == Dekopon::Action::"mail.send-across", resource)
when { context has request }
when { context.request has mail }
unless { principal == Dekopon::Principal::"alice" && context.agent == "planner"
         && context.request.mail.to == "reviewer@bob.agents.example.test" };
