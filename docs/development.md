# Development

[`ci.yml`](../.github/workflows/ci.yml) is the gate list; run its steps for what you touched. This
page holds what CI and the code don't tell you.

## Validation

Start with `git diff --check` and pass `--locked` to Cargo. The shell's differential tests need GNU
Bash on `PATH`, which macOS lacks. As root, two permission tests cannot set up their failure
(`a_secret_file_that_cannot_be_opened_still_names_its_errno` and
`a_rotated_credential_completes_the_turn_when_the_write_fails`); report them as unverified.

### Documentation gates

The toolchain-free `documentation checks` job, required through `quality (stable)`, fails when
tracked Markdown outside `CHANGELOG.md`, `AGENTS.md` and the paths `ci.yml` excludes exceeds its
word budget, or `docs/` holds more than seven Markdown files. A Markdown-only change needs no Rust build.

## Provider contract or host

Each probe under `examples/providers/` is its own Cargo workspace. Root commands don't reach it, nor
does the root `[patch]` of `tracing-core`. Never edit a checked `.wasm`: rebuild it with its
`build.sh`, pinned by `rust-toolchain.toml` and `ci/toolchain.env`;
[`wit-package.yml`](../.github/workflows/wit-package.yml) rebuilds each one and fails on a changed
byte. WIT mirrors stay byte-identical (the `wit_mirror` and `host` tests list them), and a changed
contract takes a new package version.

The `gh`, JSONPlaceholder and memory-chat providers live in their own repositories;
`ci/fetch-external-provider-components.sh examples/providers` installs the pinned releases core
tests read. After a fixture bump a fresh worktree holds stale copies: refetch before bisecting.

### Memory-optimized Wasmtime

The Raspberry Pi runs an ARM64 build against a [Wasmtime fork](../.cargo/wasmtime-optimization.toml)
that shrinks compiled-code memory. Cargo features cannot select a `[patch]`, so the build loads its
own config and lock in a separate worktree:

```console
git worktree add --detach ../dekopon-wasmtime-optimization HEAD
cd ../dekopon-wasmtime-optimization
cp .cargo/wasmtime-optimization.lock Cargo.lock
cargo --config .cargo/wasmtime-optimization.toml build --release --locked \
  -p dekopon-brokerd -p dekopon-gatewayd -p dekopon-console
```

Never copy that lock into a release checkout. When moving the pin, regenerate the lock with Cargo
in the separate worktree.

To save runner time, the optional [Wasmtime check](../.github/workflows/wasmtime-optimization.yml)
stops after the ARM64 broker tests on Rust pull requests. Merge groups also build the release CLIs
on ARM64. Main and manual runs test and build on both ARM64 and x86-64.

## Releases

Feature pull requests never edit `CHANGELOG.md`. Each user-visible change is one unwrapped commit-message
line, `Changelog: <Added|Changed|Deprecated|Removed|Fixed|Security>: <text>`.

1. Dispatch [Release from main](../.github/workflows/release-from-main.yml) on `main` with a tested
   main commit SHA and both versions. Leave `publish_commit` empty. Review the changelog, version
   diff and file list in the log. To correct a bullet, paste its text without `- ` into `original`,
   enter the `replacement` and preview again.
2. To publish, repeat those inputs with the full preview commit ID in `publish_commit`. Both tags
   point to that child of the tested commit. The versions and cumulative changelog live there.
   Main stays unchanged. The next cut takes history from the tag and new changes since its parent.
3. If prep fails before tagging, the prep PR route remains available. With the previous tags, pinned
   tools and warm Cargo caches, run [release prep](../scripts/release-prep.sh) with both versions.
   Review and merge its edits, then dispatch **Cut release** on the merge with `v<version>` and
   `dekopon-chart-<version>`, dry run first.

If crate publication stops, dispatch **Release** with the tag and `publish_to_crates`. It skips
published versions.

Each public crate needs a crates.io trusted publisher: `dekopon-agents/dekopon`, `release.yml`,
environment `crates-io`. A new crate name cannot trust-publish its first version: publish once with
an explicitly authorized scoped token, register the publisher, revoke the token. Tags and published
versions never move.

### Homebrew tap GitHub App

`GITHUB_TOKEN` cannot push to `dekopon-agents/homebrew-tap`, so the tap and website jobs mint a
token from an organization App. Set it up once:

1. Create the App, webhook off, with only **Contents: Read and write**.
2. Generate a private key, shown once.
3. Install the App on `homebrew-tap` and `dekopon-agents.github.io`.
4. Add repository secrets `TAP_APP_ID` and `TAP_APP_PRIVATE_KEY`, the whole `.pem`.

Until then both jobs warn and skip; the release publishes and the website pins it daily. Each
token expires within the hour, reaches one repository, and is the organization's.

## Before opening a pull request

Branch from current `main`, fill in the [template](../.github/pull_request_template.md) with the
validation you ran, and use a conventional commit subject. Check required checks on the exact head
you pushed.
