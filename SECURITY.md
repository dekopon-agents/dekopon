# Security policy

## Supported versions

Dekopon is pre-1.0 and makes no production security guarantees. Security fixes go into the newest
release only.

## Reporting a vulnerability

Report it through [GitHub's private vulnerability
reporting](https://github.com/dekopon-agents/dekopon/security/advisories/new), not in a public
issue. Say which version or commit is affected, what an attacker gains, how to reproduce it and, if
you know one, how to fix it. Leave out real credentials and other people's data.

If private reporting doesn't work for you, contact the organization's owners through GitHub before
you share details.

This is a volunteer project, so there's no promised response time. A maintainer acknowledges a
report when one is available, works out its scope, prepares a fix and an advisory with you, and
credits you if you like.

## What counts

In scope is anything that gets past a boundary in the [security model](docs/security-model.md): a
login that leaves the broker or serves somebody it wasn't granted to, an action nobody granted, a
chat read by somebody outside it, or one message that stops Dekopon for everybody.

Out of scope is what that page says Dekopon leaves open, and the design's
[non-goals](docs/design.md#non-goals).
