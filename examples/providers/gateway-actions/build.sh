#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
manifest="$root/examples/providers/gateway-actions/Cargo.toml"
core="$root/examples/providers/target/wasm32-unknown-unknown/release/dekopon_gateway_actions_provider.wasm"
component="$root/examples/providers/gateway-actions-provider.wasm"

"$root/examples/providers/build-component.sh" \
  "$manifest" "$core" "$component" \
  "dekopon-provider-repro-v1"
