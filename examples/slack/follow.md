# Authorize follow in Slack

Use a gateway journal and Slack thread events. Mount the [follow provider](follow-broker.yaml).
Scope both [Cedar actions](follow.cedar) to the participants, agent and parent channel; a tag that
opens a thread has the kind `channel`. They bind only the agent: anyone there can stop it.

Answering a tag from someone granted `stay` brings everybody's later messages there to the agent
for a day, unless it runs `follow leave`.
