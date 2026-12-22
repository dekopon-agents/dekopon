# dekopon-gatewayd

The gateway runs chat and models. The broker alone holds provider credentials and authorizes calls.
Check changes with `dekopon-gatewayd check <CONFIG>` before [deployment](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md).

## Tool output

`dekopon-gatewayd tool-output` prints the presets. Add `--help` for parameters, sources and refusals.
Choose [Codex](https://github.com/openai/codex/tree/8b691145/codex-rs/utils) (default) for both ends,
[pi](https://github.com/badlogic/pi-mono/tree/a0875e89/packages/coding-agent/src/core/tools) for final lines,
or [Claude](https://code.claude.com/docs/en/tools-reference) for a preview.

```yaml
toolOutput:
  default: pi
  strategies:
    review:
      budget: {lines: 400}
      keep: {head: {lines: 100}, tail: {lines: 200}}
      wholeLines: true
      text: {elision: "[{omittedLines} lines cut]"}
```

On one route set `limits: {toolOutput: review}` or `limits: {toolOutput: {strategy: review, spool: false}}`.
