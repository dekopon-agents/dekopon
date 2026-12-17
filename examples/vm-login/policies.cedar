@id("alice-prompts-vm-agents")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource)
when { context.via == "dekopon-gatewayd"
    && [Dekopon::Agent::"builder", Dekopon::Agent::"reviewer"].contains(resource) };

@id("vm-agents-run-commands")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"vm.exec",
       resource == Dekopon::Provider::"vm")
when { context.via == "dekopon-gatewayd"
    && ["builder", "reviewer"].contains(context.agent) };

// A push needs its own permit; the broker's built-in one covers only a listed default. When others
// may prompt builder, their builder commands are refused, not run without the login.
@id("alice-pushes-the-claude-login")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:anthropic/claude")
when { context.via == "dekopon-gatewayd" && context.agent == "builder"
    && context.selection == "egress" };
