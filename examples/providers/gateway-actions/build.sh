#!/usr/bin/env bash
set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
manifest="$directory/Cargo.toml"
core="$directory/target/wasm32-unknown-unknown/release/dekopon_gateway_actions_provider.wasm"
component="$directory/target/gateway-actions-provider.wasm"

"$directory/../build-component.sh" "$manifest" "$core" "$component" "dekopon-provider-repro-v1"
