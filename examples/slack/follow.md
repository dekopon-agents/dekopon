# Authorize follow in Slack

Use a gateway journal and Slack thread events. Mount the [follow provider](follow-broker.yaml).
Scope both [Cedar actions](follow.cedar) to the participants, agent and parent channel so the
operator keeps control of permissions. Answering anyone granted stay makes every later message
there reach the agent, unless it runs `follow leave`.
