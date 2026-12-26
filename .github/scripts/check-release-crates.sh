#!/usr/bin/env bash
set -euo pipefail

if [[ ! $1 =~ ^[0-9a-fA-F]{7,40}$ ]]; then
  echo "Supply a commit SHA on main" >&2
  exit 1
fi
sha=$(git rev-parse --verify "${1}^{commit}")
git cat-file blob "$sha:.github/release-crates.txt" > "$RUNNER_TEMP/release-crates.txt"

cd "$RUNNER_TEMP"
release=cm-ci-0.2.0
archive="$release-x86_64-unknown-linux-musl"
digest=da2edb6c815dde95a43c128a6d82ba793b9f79b5e55467a220f4a482b07f455a
curl --fail --location --proto '=https' --tlsv1.2 \
  "https://github.com/dekopon-agents/cm/releases/download/$release/$archive.tar.gz" \
  --output "$archive.tar.gz"
echo "$digest  $archive.tar.gz" | sha256sum --check --strict
tar -xzf "$archive.tar.gz" "$archive/cm-ci"
"./$archive/cm-ci" crate-names release-crates.txt
echo "sha=$sha" >> "$GITHUB_OUTPUT"
