# Compare shell builds

On macOS or Linux, start in the root of a checkout only you can write to, with Python 3 and
OpenSSL on your path. Try the local Slack post first.

```sh
python3 crates/dekopon-agent/examples/eval/shell/run.py 04
```

The first run builds release binaries and caches the [pinned plugins](providers.yaml) online.
Repeat offline with the same pins. The broker uses temporary loopback HTTPS services, so the
post stays local. You need no model or account. Run one benchmark at a time per checkout
because the provider cache takes an exclusive lock.

Even in warmup, a wrong answer, nonzero exit or truncated output fails the benchmark.
Alternate builds on the same quiet machine with the same task and worker count. Check the spread
before trusting a small difference. On Linux a short round can fall below one CPU clock tick.
