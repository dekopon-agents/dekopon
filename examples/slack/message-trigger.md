# Start a turn from a Slack message

An operator can set one trigger on a Slack channel route. Put the route's normal agent and
conversation selectors around this example:

```yaml
trigger:
  match: 'https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/[1-9][0-9]*(?:[/?#<>|\s]|$)'
  instructions: >-
    Verify the linked pull requests, review each at its current head, and
    summarize the findings here.
```

The pattern matches bounded raw text, including Slack's `<url|label>` link
format. Only unmentioned top-level channel messages can trigger a turn.
For a keyword instead, use a pattern such as `'(?i)\breview-me\b'`.
Omitting the trigger leaves these messages unadmitted by the trigger path.
The agent verifies targets and uses the authenticated poster's existing
Cedar grants. The trigger grants no authority and creates no PR subscription.
