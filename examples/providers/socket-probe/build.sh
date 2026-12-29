#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
manifest="$root/examples/providers/socket-probe/Cargo.toml"
core="$root/examples/providers/target/wasm32-unknown-unknown/release/dekopon_socket_probe_provider.wasm"
component="$root/examples/providers/socket-probe-provider.wasm"

"$root/examples/providers/build-component.sh" \
  "$manifest" "$core" "$component" \
  "dekopon-provider-repro-v1"
