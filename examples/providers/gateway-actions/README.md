# Gateway actions

These commands let an agent report progress, set reminders and run watches. Mount the
[component for your Dekopon release](../../../README.md#install) or build it with `./build.sh`.

Copy only the [registrations](broker.yaml) you need. Grant each separately in Cedar, like
[this progress permit](progress.cedar), so an upgrade can't add powers in a chat.

Grant `deliver-wake` for reminders and watches to the original sender or mapped channel. Grant
`check-watch` too for those that run a check. [Slack Follow](../../slack/follow.md) needs its
own setup.
