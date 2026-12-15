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

// The broker permits a configured login by default. This keeps it to alice when others may
// prompt builder; their builder commands are then refused, not run without it.
@id("only-alice-uses-the-claude-login")
forbid(principal,
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:anthropic/claude")
unless { principal == Dekopon::Principal::"alice" };
