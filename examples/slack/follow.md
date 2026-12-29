# Follow in Slack

[One-to-one DMs](../../docs/deploy.md#slack) can't use Follow. For threads, use a journal,
thread events and a `channel` route. Mount the [provider](follow-broker.yaml).
Scope both [Cedar actions](follow.cedar) to participants, agent and parent channel.
Thread-opening mentions have kind `channel`.

Answering someone granted `stay` sends the agent everybody's messages for a day.
`follow leave` or any human's thumbs-down on the bot's reply ends Follow.
