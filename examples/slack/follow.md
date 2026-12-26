# Follow in Slack

Use a journal and Slack thread events. Mount the [follow provider](follow-broker.yaml).
Scope both [Cedar actions](follow.cedar) to participants, agent and parent channel; a tag opening a
thread has kind `channel`. Anyone there can stop it.

Answering someone granted `stay` sends the agent everybody's messages for a day, unless it runs
`follow leave`.
