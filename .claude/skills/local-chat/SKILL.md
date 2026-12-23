---
name: local-chat
description: Try a prompt or config change against a local Dekopon on this Mac, read the answer and follow its trace through both daemon logs.
---

Use the operator's running read-only setup. Work in its private directory.
The paths below match [the starter](../../../examples/native-readonly/render.py).
Use the requested subject from the local transport's `allowedSubjects`.
Anyone running as the gateway user can speak as those subjects under their
existing broker grants. Leave the list, policy and credentials alone.

Send one turn at a time. Reuse the conversation ID to continue, or choose
a fresh ID to compare prompts without earlier turns.

```sh
python3 - 'drn:tel:number::15550000001' 'trial-1' 'shout hello' <<'PY'
import json, socket, sys
subject, conversation, text = sys.argv[1:]
request = {"subject": subject, "text": text,
           "conversation": {"kind": "directMessage", "id": conversation}}
with socket.socket(socket.AF_UNIX) as client:
    client.settimeout(180)
    client.connect("local.sock")
    client.sendall((json.dumps(request) + "\n").encode())
    with client.makefile("rb") as lines:
        for line in lines:
            frame = json.loads(line)
            if "reply" in frame:
                print(frame["traceId"], frame["reply"], sep="\n")
                break
        else:
            raise SystemExit("Gateway closed before the final reply")
PY
```

Copy the first line into `grep -F -- '<traceId>' logs/gatewayd.log logs/brokerd.log`,
even on failure. A daemon started without `--log-file` logs to its terminal instead. A local list refusal stops at the gateway. Keep logs private.
If the socket times out, check the logs before repeating an action.

Make the requested edit in `catalog.yaml` or `gatewayd.yaml`. Run
`dekopon-brokerd check broker.yaml && dekopon-gatewayd check gatewayd.yaml`.
Fix any errors before restarting. Follow [the Mac restart steps](../../../docs/deploy.md#one-account)
for the operator's LaunchAgents. Stop the gateway first, start the broker first,
and wait for `dekopon-brokerd probe --socket "$PWD/broker.sock"` to succeed
before starting the gateway. Send again and compare the two traces.
