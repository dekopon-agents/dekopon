# Authorize follow in Slack

Use a gateway journal and Slack thread events. Mount the follow provider, then copy the
[broker fragment](follow-broker.yaml) and scope the [Cedar permits](follow.cedar) to your
participants, agent and parent channel. Keep ordinary agent access separate. Nothing grants
follow implicitly. The agent chooses stay or leave based on the conversation and the user.

In a private Slack thread using shared journal history, an explicit mention also lets the
sender continue without another mention. To answer once and end that continuation, run
`follow leave` before the final reply. With no active invitation, this ends the sender's
continuation. An active invitation can be ended for the whole thread.
