// Who may do what, and through which gateway. Before starting the broker, chmod 0600 policies.cedar.
// Give every policy an @id: without one Cedar numbers them, and adding one renumbers the rest in the
// audit.

// Who may prompt this agent.
@id("alice-may-prompt-conditional-writer")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"conditional-writer")
when { context has via && context.via == "dekopon-gatewayd" };

// What it may then do for them. `context.via` keeps out a process that reaches the socket directly,
// and `context.agent` an agent added later.
@id("conditional-writer-surface")
permit(principal == Dekopon::Principal::"alice",
       action in [Dekopon::Action::"http-probe.fetch",
                  Dekopon::Action::"http-probe.conditional-write"],
       resource == Dekopon::Provider::"http-probe")
when { context has agent && context.agent == "conditional-writer"
    && context has via && context.via == "dekopon-gatewayd" };
