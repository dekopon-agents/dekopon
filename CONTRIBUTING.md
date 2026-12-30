# Contributing to Dekopon

A change is judged by the three goals in the [constitution](docs/design.md#constitution); a
subsystem that serves none of them is a deletion candidate. Small, reviewable changes beat
speculative framework code. Open an issue or a draft pull request before a large architectural
change.

## Development setup

Install `rustup`; it picks up the pinned compiler from the repository. Then:

```console
rustup component add rustfmt clippy
cargo install cargo-machete --version 0.9.2 --locked
cargo install cargo-deny --locked
ci/fetch-external-provider-components.sh examples/providers
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps --locked
cargo machete
cargo deny --all-features check
```

The fetch script installs provider components that the tests read and Git doesn't hold. The
providers under `examples/providers/` are a separate workspace that these commands don't reach: see
[Provider contract or host](docs/development.md#provider-contract-or-host).
[`ci.yml`](.github/workflows/ci.yml) is the whole list of checks.

Documentation follows [AGENTS.md#documentation](AGENTS.md#documentation). The `docs` CI job warns
when tracked Markdown exceeds its word budget.

## Change guidelines

[AGENTS.md](AGENTS.md) holds the rules for code, tests and documentation, for people as well as
agents. Two things concern your commits:

- Don't edit [`CHANGELOG.md`](CHANGELOG.md). Put each change a user would notice on its own line in
  a commit message, as `Changelog: <Added|Changed|Deprecated|Removed|Fixed|Security>: <text>`. The
  release collects those lines.
- Never commit credentials, private endpoints, local paths or your own configuration.

## Pull requests

Fill in the template with the checks you ran on the exact head you pushed. A pull request needs
green CI and a review by somebody who didn't write the change. The review is a human's, except under
a plan the owner approved, where a fresh adversarial reviewer stands in
([AGENTS.md](AGENTS.md#boundaries-that-must-survive)). Automated agents never approve their own
changes.
