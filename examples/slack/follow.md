# Follow in Slack

Follow lets an agent stay in a thread without being mentioned again.
[One-to-one direct messages](../../docs/deploy.md#slack) can't use it.

Use a `channel` route with thread events and a journal. Mount the Follow provider, copy its
[registration](follow-broker.yaml) and limit both [Cedar actions](follow.cedar) to participants,
an agent and the parent channel. A mention that opens a thread counts as `channel`.

**Once the agent answers a mention from someone granted `stay`, it can read everybody's messages
there until a day passes without an answer.** `follow leave` or any human's thumbs-down on the
bot's reply ends Follow.
