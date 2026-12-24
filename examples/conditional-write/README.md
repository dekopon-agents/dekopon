# The conditional writer

This Slack DM example writes only if the record is unchanged. Cedar ties the two
capabilities to the sender and agent. The broker injects the API token outside
the model and provider.

1. Create an app from the [Slack manifest](../slack/manifest.yaml).
2. Copy `secret-map.yaml.example` and add its [token file](../../docs/authorization.md#give-one-agent-a-login).
3. Replace the UID, socket, Slack IDs and API host in both configs. Use a `0700` socket directory and `0600` files.
4. Start the model endpoint, then run:

   ```console
   dekopon-brokerd --config broker.yaml
   DEKOPON_GATEWAYD_SLACK_APP_TOKEN=xapp-… DEKOPON_GATEWAYD_SLACK_BOT_TOKEN=xoxb-… \
     dekopon-gatewayd --config gatewayd.yaml
   ```

5. DM a record URL and the requested state. Check broker logs for the decision, not for the token.

Use the chart for separate UIDs. For conversation follow on supported surfaces,
[register and grant stay and leave](../slack/follow.md) explicitly.
