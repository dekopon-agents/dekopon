# Compare shell builds

From the repository root on macOS or Linux, with Python 3 and OpenSSL on your path, run

```sh
python3 crates/dekopon-agent/examples/eval/shell/run.py
```

Run once online in each checkout to build the release binaries and cache the [pinned plugins](providers.yaml).
Repeat offline with the same pins. The broker talks only to temporary loopback HTTPS services.
The Slack post stays local. No model or account is needed.

Run one benchmark command per checkout because the provider cache takes an exclusive lock.
Alternate builds on the same quiet machine. Compare the same task and worker count across runs.
To run three copies at once and add 50 ms to each service reply, try

```sh
python3 crates/dekopon-agent/examples/eval/shell/run.py --workers 3 --delay-ms 50 --rounds 20 01 04
```

One warmup round checks each [script](tasks/) before measurement. A wrong [answer](fixtures.py),
nonzero exit or truncated output fails the task and the command. Wall time covers the shell call.
Throughput includes dispatch and collecting replies. Broker CPU is user plus system time per round
divided by the number of copies. On Linux, short rounds can fall below one clock tick.
Fuel averages the sum of each plugin's argument parsing and execution per script, including children.
Peak bytes are the largest single Wasm store for that plugin. Compare timing spread before drawing
conclusions from small differences.

| Task | Work represented |
| --- | --- |
| 01 | Read one pull request |
| 02 | Filter check results with jq |
| 03 | Stop a file search after twenty matches |
| 04 | Post a Slack update |
| 05 | Extract search results with jq |
| 06 | Search downloaded page text |
| 07 | Run four GitHub child scripts from Python |
| 08 | Compute over JSON in Python |
| 09 | Run shell text tools without a plugin |
| 10 | Query a freshly seeded database |
| 11 | Pipe GitHub file contents into ripgrep |
| 12 | Parse a help request without invoking a capability |
