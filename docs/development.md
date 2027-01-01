# Development

[`ci.yml`](../.github/workflows/ci.yml) is the list of checks.
[CONTRIBUTING.md](../CONTRIBUTING.md#development-setup) has the everyday commands.

## Validation

Don't run the tests as root. `a_rotated_credential_completes_the_turn_when_the_write_fails` needs a
folder it can't write to, and root can write anywhere.

After a change to package metadata, dependencies or include lists, run `cargo package --workspace
--locked` from a clean tree: CI packages with `--no-verify`. After a workflow change, run
`actionlint`: CI doesn't.

## Provider contract or host

The providers under `examples/providers/` share a Cargo workspace of their own. Root commands don't
reach it, and neither does the root `[patch]` of `tracing-core`.

Never edit a checked-in `.wasm`. Rebuild it with its `build.sh`: CI compares the bytes. Git doesn't
hold the two gateway providers, because it can't merge them.
`ci/fetch-external-provider-components.sh examples/providers` builds those and downloads the pinned
`gh` and follow providers, which live in their own repositories. When a pin moves, an older checkout
still holds the old copies, so run it again before you look for a bug.

A changed WIT contract takes a new package version, in every copy of the file.

- Keep WIT mirrors byte-identical and bump changed published contracts. Rebuild generated Wasm
  with the pinned scripts. Preserve WIT doc comments as part of the published contract.
- For SDK or WIT changes rebuild and byte-compare the checked components.
- A provider named like an interface it imports takes a distinct package name
  (`dekopon:asset-provider` beside `dekopon:asset`).
- On macOS, a Wasm build of a provider that links zstd needs `AR_wasm32_unknown_unknown` set to
  `llvm-ar`. The system `ar` writes an empty archive. Linux CI is unaffected.

### Memory-optimized Wasmtime

The Raspberry Pi runs an ARM64 build on a [Wasmtime fork](../.cargo/wasmtime-optimization.toml) that
keeps compiled code smaller in memory. Cargo features can't choose a `[patch]`, so this build has
its own configuration and its own lock file. Stock Wasmtime
remains the default elsewhere. Build it in a separate worktree:

```console
git worktree add --detach ../dekopon-wasmtime-optimization HEAD
cd ../dekopon-wasmtime-optimization
.github/scripts/optimized_lock.py Cargo.lock
cargo --config .cargo/wasmtime-optimization.toml build --release --locked \
  -p dekopon-brokerd -p dekopon-gatewayd -p dekopon-console
```

## Releases

Dispatch [Release from main](../.github/workflows/release-from-main.yml) on `main`; its inputs say
how. Preview first, and read the changelog, the version change and the file list in the log. The
release is a child of the commit you tested, so `main` itself doesn't change. Tags and published
versions never move.

If it fails before tagging, run [`scripts/release-prep.sh`](../scripts/release-prep.sh), merge what
it changes, and dispatch **Cut release** on the merge, as a dry run first.

A release publishes only the [crates that plugins need](../.github/release-crates.txt). crates.io
limits how many a day:

- If the limit comes before the first crate, the release warns and skips crates.io for that version.
- If it comes partway, the release fails. Once the limit clears, dispatch **Release** with the tag
  and `publish_to_crates` to finish.

Each crate needs a trusted publisher on crates.io: `dekopon-agents/dekopon`, `release.yml`,
environment `crates-io`. That can't publish the first version of a new crate name. Publish it once
with a token made for that, add the publisher, and revoke the token.

- An approved execution contract covers what it lists: cut each release it allows and journal the
  version.
- Inside an approved execution contract, merge, tag, release and deploy without waiting when the
  diff does what the plan said. The review is a fresh adversarial one, of the merged head or of a
  reviewed ancestor joined by clean base merges. An Astra review that the coordinator launched
  counts. A warm Claude round is an extra check where the gate asks for one.
- Read a repository's tags and release commits before you trust what its README says about
  releasing or rely on its automation.
- A fleet re-pin moves every exact pin a provider carries, not only `dekopon-provider-*`: providers
  also pin `dekopon-core`, `-capability`, `-broker`, `-broker-protocol` and `-broker-host` at the
  workspace version.
- A provider that isn't essential does not hold up a fleet rollout. Ship without it and journal what
  blocked it.
- Verify a provider release by its release assets: the shared workflow attests the Wasm and SBOM
  files, so `gh attestation verify oci://…` returns 404 by design.

### Homebrew tap GitHub App

`GITHUB_TOKEN` can't push to another repository, so the jobs that update the tap and the website use
a GitHub App. Set it up once:

1. Create the App in the organization, with its webhook off and only **Contents: Read and write**.
2. Generate a private key. GitHub shows it once.
3. Install the App on `homebrew-tap` and `dekopon-agents.github.io`.
4. Add the repository secrets `TAP_APP_ID` and `TAP_APP_PRIVATE_KEY`, the whole `.pem`.

## Before opening a pull request

Branch from today's `main`, use a conventional commit subject, and fill in the
[template](../.github/pull_request_template.md) with the checks you ran. After the push, look at the
required checks on that exact commit.
