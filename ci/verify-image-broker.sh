#!/usr/bin/env bash
# Start the broker of a built image with a real provider, probe it and stop it.
# Requires Linux, Docker, and sudo for the broker's numeric private-file owner.
set -euo pipefail
if [ "$#" -ne 1 ]; then
  echo "usage: $0 <image>" >&2
  exit 2
fi
image=$1
work=$(mktemp -d)
container=""
cleanup() {
  if [ -n "$container" ]; then
    docker logs "$container" || true
    docker rm -f "$container" >/dev/null || true
  fi
  sudo rm -rf -- "$work"
}
trap cleanup EXIT
cat > "$work/broker.json" <<'JSON'
{
  "apiVersion": "dekopon.dev/brokerd/v1alpha1",
  "socketPath": "/proof/broker.sock",
  "providers": ["/opt/dekopon/providers/cli-probe-provider.wasm"],
  "identities": [{
    "uid": 65532,
    "principal": "image-peer",
    "actor": {"type": "service", "principal": "image-peer"}
  }]
}
JSON
chmod 0600 "$work/broker.json"
sudo chown -R 65532:65532 "$work"

container=$(docker run -d --mount "type=bind,src=$work,dst=/proof" \
  "$image" dekopon-brokerd --config /proof/broker.json)
ready=false
for ((attempt=0; attempt<60; attempt++)); do
  if [ "$(docker inspect --format '{{.State.Running}}' "$container")" != true ]; then
    echo "error: broker exited before component loading and socket startup" >&2
    exit 1
  fi
  if sudo test -S "$work/broker.sock"; then ready=true; break; fi
  sleep 1
done
if [ "$ready" != true ]; then
  echo "error: broker component-load/startup deadline exceeded" >&2
  exit 1
fi
# The broker binds only after compiling and describing the configured cli-probe component.
docker exec "$container" dekopon-brokerd probe --socket /proof/broker.sock
docker stop --time 10 "$container" >/dev/null
test "$(docker inspect --format '{{.State.ExitCode}}' "$container")" = 0
