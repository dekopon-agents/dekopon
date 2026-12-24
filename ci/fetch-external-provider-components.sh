#!/usr/bin/env bash
# Provide the provider components that tests, packaging, or image staging read and Git does not track.
# Each standalone provider pins its own release tag, checksum, and size below.
# The gateway's own two providers build from this checkout, only when an input is newer than the component.
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 DESTINATION [jsonplaceholder|memory-chat|gh|follow|gateway-actions|gateway-control ...]" >&2
  exit 2
fi

destination=$1
shift
providers=("$@")
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
tracked=$(git -C "$root" ls-files -- \
  examples/providers/jsonplaceholder examples/providers/jsonplaceholder-provider.wasm \
  examples/providers/jsonplaceholder-provider.wasm.sha256 \
  examples/providers/memory-chat examples/providers/memory-chat-provider.wasm \
  examples/providers/memory-chat-provider.wasm.sha256 \
  examples/providers/gh examples/providers/gh-provider.wasm \
  examples/providers/gh-provider.wasm.sha256 \
  examples/providers/follow-provider.wasm examples/providers/follow-provider.wasm.sha256 \
  examples/providers/gateway-actions-provider.wasm examples/providers/gateway-control-provider.wasm)
[[ -z "$tracked" ]] || {
  echo 'error: standalone provider source or generated Wasm is tracked in core:' >&2
  printf '%s\n' "$tracked" >&2
  exit 1
}
if [[ ${#providers[@]} -eq 0 ]]; then
  providers=(jsonplaceholder memory-chat gh follow gateway-actions gateway-control)
fi

seen=' '
released=()
built=()
for provider in "${providers[@]}"; do
  case "$provider" in
    jsonplaceholder|memory-chat|gh|follow) released+=("$provider") ;;
    gateway-actions|gateway-control) built+=("$provider") ;;
    *)
      echo "error: unknown external provider: $provider" >&2
      exit 2
      ;;
  esac
  if [[ "$seen" == *" $provider "* ]]; then
    echo "error: duplicate provider requested: $provider" >&2
    exit 2
  fi
  seen+="$provider "
done

for command in curl git install mktemp mv; do
  command -v "$command" >/dev/null 2>&1 || {
    echo "error: $command is required" >&2
    exit 1
  }
done
if command -v sha256sum >/dev/null 2>&1; then
  digest_of() { sha256sum "$1" | cut -d' ' -f1; }
elif command -v shasum >/dev/null 2>&1; then
  digest_of() { shasum -a 256 "$1" | cut -d' ' -f1; }
else
  echo 'error: sha256sum or shasum is required' >&2
  exit 1
fi

verify_attestations=${DEKOPON_VERIFY_PROVIDER_ATTESTATIONS:-0}
if [[ "$verify_attestations" != 0 && "$verify_attestations" != 1 ]]; then
  echo 'error: DEKOPON_VERIFY_PROVIDER_ATTESTATIONS must be 0 or 1' >&2
  exit 1
fi
if [[ "$verify_attestations" == 1 ]]; then
  command -v gh >/dev/null 2>&1 || {
    echo 'error: gh is required when attestation verification is enabled' >&2
    exit 1
  }
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/dekopon-external-providers.XXXXXX")
publish_temps=()
cleanup() {
  rm -rf "$work"
  if [[ ${#publish_temps[@]} -gt 0 ]]; then
    rm -f -- "${publish_temps[@]}"
  fi
}
trap cleanup EXIT

fetch_provider() {
  local provider=$1
  local repository asset release expected_sha expected_size signer source_ref source_digest
  case "$provider" in
    follow)
      repository=dekopon-agents/dekopon-provider-follow
      asset=follow-provider.wasm
      release=v0.1.0
      expected_sha=dac3327de5cc9701cb58c180bd6b5ccf0889337c6aba105cde550db77720e7a1
      expected_size=522938
      signer=dekopon-agents/provider-workflows/.github/workflows/release.yml
      source_ref=refs/tags/v0.1.0
      source_digest=c42d15c9b7779f5e86f83748842f5fff20bee76d
      ;;
    jsonplaceholder)
      repository=dekopon-agents/dekopon-provider-jsonplaceholder
      asset=jsonplaceholder-provider.wasm
      release=v0.3.0
      expected_sha=b20e20c675bfaa357623bfe443c2c4793938548e4cd1addc90dc23e9fe3c65c1
      expected_size=470999
      signer="$repository/.github/workflows/release.yml"
      source_ref=refs/tags/v0.3.0
      source_digest=2deb4e8931c025055ec2f7ba96ca124d894093f5
      ;;
    gh)
      repository=dekopon-agents/dekopon-provider-gh
      asset=gh-provider.wasm
      release=v0.11.1
      expected_sha=b2abb6a8a2dec689cb345b2b394b41a291d66196b2672a8fd86a014fe5cdee32
      expected_size=2915587
      signer=dekopon-agents/provider-workflows/.github/workflows/release.yml
      source_ref=refs/tags/v0.11.1
      source_digest=f207a05b35a1080165389d9a46af3bb3dbd7a52e
      ;;
    memory-chat)
      repository=dekopon-agents/dekopon-provider-memory-chat
      asset=memory-chat-provider.wasm
      release=v0.5.0
      expected_sha=42488b0970422ab58a69f0abdd95aafd12f08bf1f16feca9ff59dae7acd10dc3
      expected_size=243968
      # v0.5.0 builds through the shared reusable workflow, so the attestation's signer
      # identity is provider-workflows' release.yml, not this repository's caller stub.
      signer=dekopon-agents/provider-workflows/.github/workflows/release.yml
      source_ref=refs/tags/v0.5.0
      source_digest=f9df308b31a2a4f75b55c606cdb42fbe0c0fcc59
      ;;
    *)
      echo "error: unknown external provider: $provider" >&2
      exit 2
      ;;
  esac

  local provider_work="$work/$provider"
  local base="https://github.com/$repository/releases/download/$release"
  mkdir -p "$provider_work"
  curl --user-agent dekopon-fixture-fetch --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
    "$base/$asset" --output "$provider_work/$asset"
  curl --user-agent dekopon-fixture-fetch --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
    "$base/$asset.sha256" --output "$provider_work/$asset.sha256"

  local published actual size
  published=$(awk 'NF == 2 { print $1 ":" $2 }' "$provider_work/$asset.sha256")
  [[ "$published" == "$expected_sha:$asset" ]] || {
    echo "error: $repository $release published an unexpected checksum sidecar" >&2
    exit 1
  }
  actual=$(digest_of "$provider_work/$asset")
  [[ "$actual" == "$expected_sha" ]] || {
    echo "error: $asset digest mismatch: expected $expected_sha, got $actual" >&2
    exit 1
  }
  size=$(wc -c <"$provider_work/$asset" | tr -d '[:space:]')
  [[ "$size" == "$expected_size" ]] || {
    echo "error: $asset size mismatch: expected $expected_size, got $size" >&2
    exit 1
  }
  if [[ "$verify_attestations" == 1 ]]; then
    gh attestation verify "$provider_work/$asset" \
      --repo "$repository" \
      --predicate-type https://slsa.dev/provenance/v1 \
      --signer-workflow "$signer" \
      --source-ref "$source_ref" \
      --source-digest "$source_digest" >/dev/null
  fi

  printf 'verified %s %s: %s bytes, sha256 %s\n' \
    "$repository" "$release" "$size" "$expected_sha"
}

publish_provider() {
  local provider=$1
  local asset
  case "$provider" in
    jsonplaceholder) asset=jsonplaceholder-provider.wasm ;;
    memory-chat) asset=memory-chat-provider.wasm ;;
    gh) asset=gh-provider.wasm ;;
    follow) asset=follow-provider.wasm ;;
  esac

  local component_temp sidecar_temp
  component_temp=$(mktemp "$destination/.$asset.XXXXXX")
  publish_temps+=("$component_temp")
  sidecar_temp=$(mktemp "$destination/.$asset.sha256.XXXXXX")
  publish_temps+=("$sidecar_temp")
  install -m 0644 "$work/$provider/$asset" "$component_temp"
  install -m 0644 "$work/$provider/$asset.sha256" "$sidecar_temp"
  mv -f -- "$sidecar_temp" "$destination/$asset.sha256"
  mv -f -- "$component_temp" "$destination/$asset"
}

# Put the pinned wasm-tools on PATH for build.sh when the machine has another version or none.
use_pinned_wasm_tools() {
  # shellcheck source=/dev/null
  source "$root/ci/toolchain.env"
  local installed="$root/target/component-tools/wasm-tools-$WASM_TOOLS_VERSION"
  local pinned="wasm-tools $WASM_TOOLS_VERSION"
  if [[ "$(wasm-tools --version 2>/dev/null) " == "$pinned "* ]]; then
    return
  fi
  if [[ "$("$installed/wasm-tools" --version 2>/dev/null) " != "$pinned "* ]]; then
    local platform expected
    case "$(uname -s)-$(uname -m)" in
      Linux-x86_64) platform=x86_64-linux expected=$WASM_TOOLS_SHA256 ;;
      Linux-aarch64) platform=aarch64-linux expected=$WASM_TOOLS_SHA256_AARCH64_LINUX ;;
      Darwin-arm64) platform=aarch64-macos expected=$WASM_TOOLS_SHA256_AARCH64_MACOS ;;
      # build.sh names the version to install.
      *) return ;;
    esac
    local archive="wasm-tools-$WASM_TOOLS_VERSION-$platform.tar.gz"
    curl --user-agent dekopon-fixture-fetch --fail --silent --show-error --location --proto '=https' --tlsv1.2 \
      "https://github.com/bytecodealliance/wasm-tools/releases/download/v$WASM_TOOLS_VERSION/$archive" \
      --output "$work/$archive"
    local actual
    actual=$(digest_of "$work/$archive")
    [[ "$actual" == "$expected" ]] || {
      echo "error: $archive digest mismatch: expected $expected, got $actual" >&2
      exit 1
    }
    mkdir -p "$work/wasm-tools" "$installed"
    tar -xzf "$work/$archive" -C "$work/wasm-tools" --strip-components 1
    install -m 0755 "$work/wasm-tools/wasm-tools" "$installed/wasm-tools"
  fi
  PATH="$installed:$PATH"
}

build_provider() {
  local provider=$1
  local directory="$root/examples/providers/$provider"
  local component="$directory-provider.wasm"
  local changed=missing
  if [[ -f "$component" ]]; then
    # Wider than what the build reads; Cargo settles whether a newer file changes anything.
    changed=$(find "$directory" "$root/crates" "$root/Cargo.toml" "$root/rust-toolchain.toml" \
      "$root/ci/toolchain.env" "$root/examples/providers/build-component.sh" \
      -path "$directory/target" -prune -o -newer "$component" -print -quit)
  fi
  if [[ -n "$changed" ]]; then
    use_pinned_wasm_tools
    "$directory/build.sh"
  else
    printf '%s is up to date\n' "$component"
  fi
  if [[ ! "$component" -ef "$destination/$provider-provider.wasm" ]]; then
    install -m 0644 "$component" "$destination/$provider-provider.wasm"
  fi
}

# Do not change the destination until every requested asset has downloaded and verified.
# Bash 3.2, macOS's own, calls an empty array unbound.
for provider in ${released[@]+"${released[@]}"}; do
  fetch_provider "$provider"
done
mkdir -p "$destination"
for provider in ${released[@]+"${released[@]}"}; do
  publish_provider "$provider"
done
for provider in ${built[@]+"${built[@]}"}; do
  build_provider "$provider"
done
