#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
manifest="$root/examples/providers/gateway-control/Cargo.toml"
core="$root/examples/providers/gateway-control/target/wasm32-unknown-unknown/release/dekopon_gateway_control_provider.wasm"
component="$root/examples/providers/gateway-control-provider.wasm"

"$root/examples/providers/build-component.sh" \
  "$manifest" "$core" "$component" \
  "dekopon-provider-repro-v1"
