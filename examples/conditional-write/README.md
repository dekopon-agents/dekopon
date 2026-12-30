# The conditional writer

This Slack direct-message example grants one sender and one agent two capabilities in Cedar.
The only update is `POST {}`. Use an API where that does the job and the server enforces `If-Match`.

The API must also show the ETag in the visible part of the response body because `fetch` omits
header values. The agent's instructions require it to pass that value as `--expected-etag`.
If the agent omits it, the command can write despite a change since that first read.
The write reports the ETag it observes even on a mismatch.

Both daemons run as you, so anything else running as you can read the API token. Use the
[chart](../../docs/deploy.md#kubernetes) for separate user IDs.

1. Create a Slack app from the [manifest](../slack/manifest.yaml) and
   [install it and get both tokens](../../docs/deploy.md#slack).
2. Copy `secret-map.yaml.example` to `secret-map.yaml` and install the API token as its header says.
3. Replace the UID and socket path in `broker.yaml` and `gatewayd.yaml`, and the Slack IDs in
   `broker.yaml`. Replace the API host in both `broker.yaml` and `secret-map.yaml`, and the token
   path in the map. Use mode `0700` for the socket directory and `0600` for the files.
4. Start the model endpoint named in `gatewayd.yaml`, then run each daemon in its own terminal.

   ```console
   dekopon-brokerd --config broker.yaml
   DEKOPON_GATEWAYD_SLACK_APP_TOKEN=xapp-… DEKOPON_GATEWAYD_SLACK_BOT_TOKEN=xoxb-… \
     dekopon-gatewayd --config gatewayd.yaml
   ```

5. Send the agent a direct message with the record URL and ask for the update.

For [Follow](../slack/follow.md) in Slack threads, register and grant `stay` and `leave` separately.
