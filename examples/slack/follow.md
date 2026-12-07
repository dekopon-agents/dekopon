# Authorize follow in Slack

Use a gateway journal and Slack thread events. Mount the [follow provider](follow-broker.yaml).
Scope both [Cedar actions](follow.cedar) to the participants, agent and parent channel so the
operator keeps control of permissions. The agent chooses stay or leave. In a private Slack thread
with shared journal history, run `follow leave` before delivering an answer-once reply.
