#!/usr/bin/env bash
set -euo pipefail

# rust-cache takes every directory named `tests` under target for a compiler target, and reports
# errors for the crates `cargo package` unpacked there.
if [[ -d target/package ]]; then
  find target/package -mindepth 2 -maxdepth 2 -type d -name tests -exec rm -rf {} +
fi
