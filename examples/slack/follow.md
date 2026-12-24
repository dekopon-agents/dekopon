# Authorize follow in Slack

Use a gateway journal and Slack thread events. Mount the [follow provider](follow-broker.yaml).
Scope both [Cedar actions](follow.cedar) to the participants, agent and parent channel. They bind
only the agent: whatever they say, anyone in the chat can stop it. In a private Slack thread, run
`follow leave` before delivering an answer-once reply.
