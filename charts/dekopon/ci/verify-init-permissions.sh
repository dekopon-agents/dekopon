#!/usr/bin/env bash
# Prove the init container produces files dekopon-brokerd and dekopon-gatewayd will accept, and that the
# ChatGPT credential is seeded exactly once.
#
# A rendered manifest that looks right is not the same as a file that survives O_NOFOLLOW plus an
# owner and mode check, so this renders the chart, pulls the init container's *actual* command out
# of the manifest, and runs it verbatim in a container under the securityContext the chart renders,
# against a fixture built to match a Kubernetes projected volume exactly: real files under
# ..<timestamp>/, ..data -> ..<timestamp>, and key -> ..data/key.
#
# It also asserts that the chart refuses to render when any of the six state subdirectories
# (providerSet, journal, wakes, oauth2Records, either ChatGPT credential directory) is config-check,
# with or without configCheck.enabled.
#
# It asserts the filesystem tiers as each distinct UID and runs the rendered config-check
# init and the broker built from this checkout, on the image's runtime base, against a non-sticky
# tmpfs before accepting the hook.
#
# Requires: helm, docker (with linux/arm64 emulation or an arm64 host), python3, and BROKER_BINARY,
# a dekopon-brokerd built for PLATFORM.
#
#   BROKER_BINARY=target/aarch64-unknown-linux-gnu/debug/dekopon-brokerd charts/dekopon/ci/verify-init-permissions.sh
#   PLATFORM=linux/amd64 BROKER_BINARY=target/debug/dekopon-brokerd charts/dekopon/ci/verify-init-permissions.sh
set -euo pipefail

chart_dir=$(cd "$(dirname "$0")/.." && pwd)
values="$chart_dir/values-pr-summarizer-linter.yaml"
work=$(mktemp -d)
resource="dekopon-init-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
: > "$work/volumes"
: > "$work/containers"
cleanup() {
  command docker run --rm --label campaign=dekopon -v /dev/shm:/host-shm "$busybox" \
    rm -rf "/host-shm/$resource" >/dev/null 2>&1 || true
  while IFS= read -r name; do command docker rm -f "$name" >/dev/null 2>&1 || true; done < "$work/containers"
  while IFS= read -r name; do command docker volume rm "$name" >/dev/null 2>&1 || true; done < "$work/volumes"
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
# Unique owned names allow unconditional cleanup even when a Docker client is interrupted.
docker() {
  if [ "$1" = run ]; then
    shift
    local name
    name="$resource-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
    echo "$name" >> "$work/containers"
    command docker run --name "$name" --label campaign=dekopon "$@"
  elif [ "$1" = volume ] && [ "$2" = create ]; then
    command docker volume create --label campaign=dekopon "$3"
  else
    command docker "$@"
  fi
}

platform=${PLATFORM:-linux/arm64}
broker_binary=$(realpath -e "${BROKER_BINARY:?set BROKER_BINARY to a dekopon-brokerd built for $platform}")
runtime_base=$(sed -n 's/^FROM //p' "$chart_dir/../../Dockerfile")
busybox=busybox@sha256:fc6dddc4c44b1bfe37f41cae8e67d1693828e8f42a91862816d7953e2c9d3f23
python_image=python:3.13-alpine

# --------------------------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------------------------
extract='import yaml,sys
docs=[d for d in yaml.safe_load_all(sys.stdin) if d]
dep=[d for d in docs if d["kind"]=="Deployment"][0]
ic=dep["spec"]["template"]["spec"]["initContainers"][0]
assert ic["name"]=="prepare-files", ic["name"]
pod=dep["spec"]["template"]["spec"]
assert pod["securityContext"]["runAsUser"]==65532
assert pod["securityContext"]["runAsGroup"]==65532
assert pod["securityContext"]["supplementalGroups"]==[65534]
assert "fsGroup" not in pod["securityContext"]
security=ic["securityContext"]
assert security["runAsUser"]==security["runAsGroup"]==0
assert security["capabilities"]=={"drop":["ALL"],"add":["CHOWN","FOWNER"]}
assert security["readOnlyRootFilesystem"] and not security["allowPrivilegeEscalation"]
gateway=next(c for c in pod["containers"] if c["name"]=="gateway")
broker=next(c for c in pod["initContainers"] if c["name"]=="broker")
if not any(m.get("subPath")=="providers" for m in broker["volumeMounts"]):
    assert "precompile" not in [c["name"] for c in pod["initContainers"]]
for probe in ("startupProbe", "readinessProbe"):
    assert broker[probe]["exec"]["command"] == ["dekopon-brokerd", "probe", "--socket", "/run/dekopon/broker.sock"]
assert "livenessProbe" not in broker
for c,uid in ((gateway,65533),(broker,65532)):
    assert c["securityContext"]["runAsUser"]==c["securityContext"]["runAsGroup"]==uid
    assert c["securityContext"]["capabilities"]=={"drop":["ALL"]}
    assert c["securityContext"]["readOnlyRootFilesystem"]
    assert not c["securityContext"]["allowPrivilegeEscalation"]
gm={m["name"]:m for m in gateway["volumeMounts"]}
bm={m["name"]:m for m in broker["volumeMounts"]}
# Neither daemon mounts the claim root. Each reaches only its own subPath views of it: a credential
# subdirectory when that family is enabled, and the broker-only OAuth records and managed provider
# set. A mount of the claim itself has no subPath and fails here.
records={"name":"state","mountPath":"/var/lib/dekopon/oauth2-records","subPath":"broker-oauth2-records"}
claim_views={"broker-chatgpt":"/var/lib/dekopon/broker-chatgpt","providers":"/var/lib/dekopon/providers",
             "broker-oauth2-records":records["mountPath"]}
broker_state=[m for m in broker["volumeMounts"] if m["name"]=="state"]
gateway_state=[m for m in gateway["volumeMounts"] if m["name"]=="state"]
assert broker_state.count(records)==1, broker_state
assert all(m["mountPath"]!=records["mountPath"] and m.get("subPath")!=records["subPath"]
           for m in gateway["volumeMounts"]), gateway["volumeMounts"]
for m in broker_state:
    assert claim_views.get(m.get("subPath"))==m["mountPath"], m
gateway_claim_views={"chatgpt":"/var/lib/dekopon/chatgpt", "gateway-journal":"/var/lib/dekopon-gatewayd/journal", "gateway-assets":"/var/lib/dekopon-gatewayd/assets", "gateway-wakes":"/var/lib/dekopon-gatewayd/wakes"}
for m in gateway_state:
    assert gateway_claim_views.get(m.get("subPath"))==m["mountPath"], m
assert "config" not in gm and "gateway-config" not in bm
assert "tmp" not in gm and "gateway-tmp" not in bm
volumes={v["name"]:v for v in pod["volumes"]}
assert volumes["gateway-tmp"]["emptyDir"]=={"sizeLimit":"1152Mi"}
assert volumes["tmp"]["emptyDir"]=={"medium":"Memory", "sizeLimit":"16Mi"}
assert volumes["broker-assets"]["emptyDir"]=={"sizeLimit":"1152Mi"}
assert "broker-assets" not in gm
assert bm["broker-assets"]["mountPath"]=="/var/lib/dekopon-assets"
assert "config-source" not in gm and "config-source" not in bm
expected={"config":"/etc/dekopon", "runtime":"/run/dekopon", "state":"/var/lib/dekopon"}
if "config-source" in volumes:
    expected["config-source"]="/dekopon-source"
expected.update({"broker-assets": "/var/lib/dekopon-assets"})
for name in (v for v in volumes if v.startswith("skills-")):
    assert volumes[name]["configMap"]["defaultMode"] & 0o022 == 0
    assert name not in {m["name"] for m in ic["volumeMounts"]}
    assert gm[name]["mountPath"].startswith("/etc/dekopon-skills/") and gm[name]["readOnly"] and "subPath" not in gm[name]
    assert name not in bm
if "provider-storage" in bm:
    expected.update({"provider-storage":"/var/lib/dekopon-provider-storage"})
assert {m["name"]:m["mountPath"] for m in ic["volumeMounts"]}==expected
assert gm["gateway-config"]=={"name":"gateway-config","mountPath":"/etc/dekopon-gateway","readOnly":True}
assert bm["config"]["mountPath"]=="/etc/dekopon"
assert gm["runtime"]["mountPath"]==bm["runtime"]["mountPath"]=="/run/dekopon"
config=next(d["stringData"] for d in docs if d["kind"]=="Secret" and "broker.yaml" in d.get("stringData",{}))
broker_config=yaml.safe_load(config["broker.yaml"])
gateway_source=next(d["stringData"] for d in docs if d["kind"]=="Secret" and "gatewayd.yaml" in d.get("stringData",{}))
gateway_config=yaml.safe_load(gateway_source["gatewayd.yaml"])
assert gateway_config["broker"]["serverUid"]==broker["securityContext"]["runAsUser"]
peers={p["uid"]:p for p in broker_config["identities"]}
assert "attestor" in peers[gateway["securityContext"]["runAsUser"]]
assert 65532 in peers and "attestor" not in peers[65532]
assert ic["command"]==["/bin/sh","-c"]
assert ic["image"]=="busybox@sha256:fc6dddc4c44b1bfe37f41cae8e67d1693828e8f42a91862816d7953e2c9d3f23"
sys.stdout.write(ic["args"][0])'

# render_init <output-file> [extra helm args...]
render_init() {
  local out="$1"; shift
  helm template dekopon "$chart_dir" -f "$values" "$@" > "$work/render.yaml"
  if python3 -c 'import yaml' 2>/dev/null; then
    python3 -c "$extract" < "$work/render.yaml" > "$out"
  else
    docker run --rm -i -e PROG="$extract" "$python_image" \
      sh -c 'pip install --quiet --disable-pip-version-check pyyaml >/dev/null 2>&1; exec python3 -c "$PROG"' \
      < "$work/render.yaml" > "$out"
  fi
}

# run_init <script-file> — the rendered securityContext: root, everything dropped except CHOWN and
# FOWNER, no new privileges, read-only root filesystem.
run_init() {
  docker run --rm --platform "$platform" \
    --user 0:0 --group-add=65534 --cap-drop=ALL --cap-add=CHOWN --cap-add=FOWNER \
    --security-opt=no-new-privileges --read-only \
    -v "${resource}-src":/dekopon-source:ro \
    -v "${resource}-etc":/etc/dekopon -v "${resource}-gateway-etc":/etc/dekopon-gateway \
    -v "${resource}-run":/run/dekopon -v "${resource}-state":/var/lib/dekopon \
    -v "${resource}-storage":/var/lib/dekopon-provider-storage \
    -v "${resource}-assets":/var/lib/dekopon-assets \
    "$busybox" /bin/sh -c "$(cat "$1")"
}

# on_state <shell> — an unrestricted helper against the claim, for building fixtures and reading
# results back. Never the thing under test.
on_state() {
  docker run --rm -i --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" sh -s
}

reset_mounts() {
  docker run --rm --platform "$platform" -v "${resource}-etc":/a -v "${resource}-run":/b -v "${resource}-state":/c \
    -v "${resource}-storage":/d -v "${resource}-gateway-etc":/f -v "${resource}-assets":/g "$busybox" \
    sh -c 'chmod 0777 /a /b /c /d /f /g; chown 0:0 /a /b /c /d /f /g'
}

credential_digest() {
  on_state <<'EOF' | tr -d '[:space:]'
sha256sum /var/lib/dekopon/chatgpt/chatgpt-auth.json | cut -d' ' -f1
EOF
}

broker_credential_digest() {
  on_state <<'EOF' | tr -d '[:space:]'
sha256sum /var/lib/dekopon/broker-chatgpt/chatgpt-auth.json | cut -d' ' -f1
EOF
}

# run_as_runtime <script-file> — an unprivileged UID 65532 check against the broker's own mounts.
# The claim root is root-owned 0700 and no daemon traverses it, so this mounts the broker credential
# subdirectory by subPath exactly as the rendered broker container does.
run_as_runtime() {
  docker run --rm -i --platform "$platform" --user 65532:65532 --cap-drop=ALL \
    --security-opt=no-new-privileges \
    -v "${resource}-etc":/etc/dekopon -v "${resource}-run":/run/dekopon \
    --mount "type=volume,src=${resource}-state,dst=/var/lib/dekopon/broker-chatgpt,volume-subpath=broker-chatgpt" \
    "$python_image" python3 - < "$1"
}

# render <output-file> [extra helm args...] — the whole manifest, for mount assertions.
render() {
  local out="$1"; shift
  helm template dekopon "$chart_dir" -f "$values" "$@" > "$out"
}

# python_yaml <program> <input-file> — run a PyYAML program, locally or in a container.
python_yaml() {
  if python3 -c 'import yaml' 2>/dev/null; then
    python3 -c "$1" < "$2"
  else
    docker run --rm -i -e PROG="$1" "$python_image" \
      sh -c 'pip install --quiet --disable-pip-version-check pyyaml >/dev/null 2>&1; exec python3 -c "$PROG"' \
      < "$2"
  fi
}

assert_eq() {
  if [ "$2" = "$3" ]; then
    echo "PASS $1"
  else
    echo "FAIL $1: got '$2', want '$3'" >&2
    exit 1
  fi
}

for suffix in src live etc gateway-etc run state storage assets asset-probe; do
  v="$resource-$suffix"
  if docker volume inspect "$v" >/dev/null 2>&1; then
    echo "refusing preexisting test volume $v" >&2
    exit 1
  fi
  # Register before Docker can allocate and then fail or be interrupted.
  echo "$v" >> "$work/volumes"
  docker volume create "$v" >/dev/null
done

echo "==> building a projected-volume fixture (symlink farm, root-owned, 0400)"
python3 "$chart_dir/ci/check-init-cleanup.py" "$0"
docker run --rm -i --platform "$platform" -v "${resource}-src":/dekopon-source \
  -v "${resource}-live":/live "$busybox" sh -s <<'FIXTURE'
set -eu
stamp=..2026_08_18_00_00_00.000000000
cd /live
mkdir "$stamp"
printf 'apiVersion: dekopon.dev/brokerd/v1alpha1\n' > "$stamp/broker.yaml"
printf '@id("x") permit(principal, action, resource);\n' > "$stamp/policies.cedar"
printf 'apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: ci\nsecrets: []\n' > "$stamp/secret-map.yaml"
chmod 0444 "$stamp"/*
ln -s "$stamp" ..data
for k in broker.yaml policies.cedar secret-map.yaml; do
  ln -s "..data/$k" "$k"
done
cd /dekopon-source
mkdir "$stamp"
printf 'BOOTSTRAP-TOKEN\n' > "$stamp/vault-token"
printf '{"refresh":"SEED-REFRESH-TOKEN","expires_at":0}\n' > "$stamp/chatgpt-auth.json"
printf '{"refresh":"BROKER-SEED-REFRESH-TOKEN","expires_at":0}\n' > "$stamp/broker-chatgpt-auth.json"
printf 'PRIVATE-APP-KEY\n' > "$stamp/private-app-key.pem"
chmod 0400 "$stamp"/*
ln -sfn "$stamp" ..data
for k in vault-token chatgpt-auth.json broker-chatgpt-auth.json private-app-key.pem; do
  ln -sfn "..data/$k" "$k"
done
chmod 0755 /dekopon-source
FIXTURE

# --------------------------------------------------------------------------------------------
# Part 1: broker projections, bootstrap copy and filesystem permissions
# --------------------------------------------------------------------------------------------
render_init "$work/init.sh" --set-json 'broker.secretBootstrapFiles=[{"file":"vault-token","existingSecret":"vault","existingSecretKey":"token"}]'

echo "==> (a) cold start"
reset_mounts
run_init "$work/init.sh"

echo "==> durable asset store is writable on a local filesystem as the gateway UID"
# AppVersion can name a release whose image is not published until this CI passes.
render_init "$work/assets-init.sh" --set gateway.journal.enabled=true --set gateway.assets.enabled=true --set image.tag=v0.51.0
run_init "$work/assets-init.sh"
gateway_image=$(python_yaml '
import sys,yaml
docs=list(yaml.safe_load_all(sys.stdin))
pod=next(d for d in docs if d and d["kind"]=="Deployment")["spec"]["template"]["spec"]
gateway=next(c for c in pod["containers"] if c["name"]=="gateway")
assert gateway["securityContext"]["runAsUser"]==65533
assert {"name":"state","mountPath":"/var/lib/dekopon-gatewayd/assets","subPath":"gateway-assets"} in gateway["volumeMounts"]
print(gateway["image"])
' "$work/render.yaml")
docker run --rm --platform "$platform" -v "${resource}-asset-probe":/probe "$busybox" \
  sh -ec 'cp /bin/busybox /probe/busybox; chmod 0755 /probe /probe/busybox'
docker run --rm --platform "$platform" --user 65533:65533 --cap-drop=ALL \
  --security-opt=no-new-privileges --read-only \
  --mount "type=volume,src=${resource}-state,dst=/var/lib/dekopon-gatewayd/assets,volume-subpath=gateway-assets" \
  --mount "type=volume,src=${resource}-asset-probe,dst=/probe,readonly" \
  --entrypoint /probe/busybox "$gateway_image" sh -ec 'umask 077; printf writable > /var/lib/dekopon-gatewayd/assets/witness; test "$(/probe/busybox cat /var/lib/dekopon-gatewayd/assets/witness)" = writable; test "$(/probe/busybox stat -c %a /var/lib/dekopon-gatewayd/assets)" = 700'

echo "PASS the rendered gateway writes the durable asset store as UID 65533"

echo "==> (b) in-place restart: the emptyDirs still hold the previous run's 0700 directories"
run_init "$work/init.sh"
root_perms=$(docker run --rm --platform "$platform" -v "${resource}-assets":/s "$busybox" \
  sh -c "stat -c '%u:%g:%a:%F' /s")
assert_eq "broker assets root permissions" "$root_perms" "65532:65532:700:directory"

for path in /tmp/assets /etc/dekopon /dekopon-source/assets /opt/dekopon/providers/assets /var/lib/dekopon-assets/../assets; do
  if helm template dekopon "$chart_dir" -f "$values" \
    --set brokerAssets.rootPath="$path" >/dev/null 2>&1; then
    echo "FAIL broker assets accepted overlapping or noncanonical path $path" >&2
    exit 1
  fi
done
if helm template dekopon "$chart_dir" -f "$values" \
  --set providerStorage.enabled=true \
  --set providerStorage.rootPath=/var/lib/dekopon-assets >/dev/null 2>&1; then
  echo "FAIL provider storage accepted the broker assets path" >&2
  exit 1
fi

echo "==> stat of the result"
docker run --rm --platform "$platform" \
  -v "${resource}-etc":/etc/dekopon -v "${resource}-run":/run/dekopon -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%n  uid=%u gid=%g mode=%a links=%h %F' /etc/dekopon/* /etc/dekopon /run/dekopon /var/lib/dekopon"

echo "==> broker filesystem tier checks, as UID 65532 (not real-daemon proof)"
cat > "$work/check.py" <<'CHECK'
import os, stat, sys
euid = os.geteuid()
fail = []
def ok(c, m):
    print(("PASS " if c else "FAIL ") + m)
    if not c:
        fail.append(m)

def owned_file(path, mask, label):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as e:
        ok(False, f"{label}: {path} O_NOFOLLOW open failed ({e.strerror})")
        return
    st = os.fstat(fd)
    os.close(fd)
    ok(stat.S_ISREG(st.st_mode) and st.st_uid == euid
       and (st.st_mode & mask) == 0 and st.st_nlink == 1,
       f"{label}: {path} uid={st.st_uid} mode={oct(st.st_mode & 0o7777)} "
       f"nlink={st.st_nlink} mask={oct(mask)}")

def ancestors(d):
    p = d
    while True:
        st = os.lstat(p)
        ok(stat.S_ISDIR(st.st_mode)
           and ((st.st_mode & 0o022) == 0 or (st.st_mode & 0o1000) != 0),
           f"ancestor {p} mode={oct(st.st_mode & 0o7777)}")
        if p == "/":
            break
        p = os.path.dirname(p) or "/"

owned_file("/etc/dekopon/vault-token", 0o077, "bootstrap credential")
root = "/etc/dekopon/.@live"
ok(os.statvfs(root).f_flag & os.ST_RDONLY, "broker projection is read-only")
for name in ("broker.yaml", "policies.cedar", "secret-map.yaml"):
    alias = f"/etc/dekopon/{name}"
    st = os.stat(alias)
    ok(os.readlink(alias) == f".@live/{name}" and os.readlink(f"{root}/{name}") == f"..data/{name}"
       and stat.S_ISREG(st.st_mode) and st.st_uid == 0 and stat.S_IMODE(st.st_mode) == 0o444
       and st.st_nlink == 1, f"{name} resolves to the root-owned 0444 projection")
print("== Tier D: the IPC parent and every ancestor ==")
ancestors("/run/dekopon")
st = os.lstat("/run/dekopon")
ok(st.st_uid == 65532 and st.st_gid == 65534 and stat.S_IMODE(st.st_mode) == 0o710,
   "IPC parent is broker-owned, group-traversable and group-nonwritable")
print()
print("FAILURES:", len(fail))
sys.exit(1 if fail else 0)
CHECK
docker run --rm -i --platform "$platform" --user 65532:65532 --group-add=65534 --cap-drop=ALL \
  --security-opt=no-new-privileges \
  -v "${resource}-etc":/etc/dekopon:ro -v "${resource}-run":/run/dekopon \
  -v "${resource}-live":/etc/dekopon/.@live:ro "$python_image" python3 - < "$work/check.py"

# --------------------------------------------------------------------------------------------
# Part 2: the ChatGPT credential, which is seeded once and then owned by the daemon
# --------------------------------------------------------------------------------------------
echo
echo "==> (c) ChatGPT credential enabled: cold start with nothing in the volume"
render_init "$work/init-chatgpt.sh" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth
reset_mounts
run_init "$work/init-chatgpt.sh"

docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%n  uid=%u gid=%g mode=%a links=%h %F' /var/lib/dekopon/chatgpt /var/lib/dekopon/chatgpt/chatgpt-auth.json"

seeded=$(credential_digest)
source_digest=$(docker run --rm --platform "$platform" -v "${resource}-src":/s "$busybox" \
  sh -c 'sha256sum /s/chatgpt-auth.json | cut -d" " -f1' | tr -d '[:space:]')
assert_eq "cold start seeded the credential from the Secret" "$seeded" "$source_digest"

perms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%g:%a:%h:%F' /var/lib/dekopon/chatgpt/chatgpt-auth.json")
assert_eq "credential file permissions" "$perms" "65533:65533:600:1:regular file"
dperms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%a:%F' /var/lib/dekopon/chatgpt")
assert_eq "credential directory permissions" "$dperms" "65533:700:directory"

echo
echo "==> (d) the daemon rotates it: temp sibling + rename, exactly as save_credentials does,"
echo "        running as UID 65533 — this is what the 0700 directory is for"
cat > "$work/rotate.py" <<'ROTATE'
import json, os, stat, sys
path = "/var/lib/dekopon/chatgpt/chatgpt-auth.json"
# save_credentials replaces the extension rather than appending: chatgpt-auth.json -> .tmp-<pid>
temporary = os.path.splitext(path)[0] + f".tmp-{os.getpid()}"
fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w") as handle:
    json.dump({"refresh": "ROTATED-REFRESH-TOKEN", "expires_at": 1}, handle)
    handle.write("\n")
    handle.flush()
    os.fsync(handle.fileno())
os.replace(temporary, path)
st = os.lstat(path)
assert st.st_uid == os.geteuid() and (st.st_mode & 0o077) == 0 and st.st_nlink == 1, st
print(f"PASS daemon wrote a temp sibling and renamed it over the target as uid {os.geteuid()}")
ROTATE
docker run --rm -i --platform "$platform" --user 65533:65533 --group-add=65534 --cap-drop=ALL \
  --security-opt=no-new-privileges --mount "type=volume,src=${resource}-state,dst=/var/lib/dekopon/chatgpt,volume-subpath=chatgpt" \
  "$python_image" python3 - < "$work/rotate.py"

rotated=$(credential_digest)
if [ "$rotated" = "$seeded" ]; then
  echo "FAIL rotation did not change the file; the rest of this test would be meaningless" >&2
  exit 1
fi

echo
echo "==> (e) SEED ONCE: restart the pod and assert the rotated credential survives byte-for-byte"
# Everything a restart does: emptyDirs are recreated root-owned 0777, the claim persists.
docker volume rm -f "${resource}-etc" "${resource}-run" >/dev/null
docker volume create "${resource}-etc" >/dev/null
docker volume create "${resource}-run" >/dev/null
docker run --rm --platform "$platform" -v "${resource}-etc":/a -v "${resource}-run":/b "$busybox" \
  sh -c 'chmod 0777 /a /b; chown 0:0 /a /b'
run_init "$work/init-chatgpt.sh"
after_restart=$(credential_digest)
assert_eq "the live credential survived a restart unchanged" "$after_restart" "$rotated"

echo "==> (f) and again after an in-place restart where the emptyDirs also persist"
run_init "$work/init-chatgpt.sh"
after_second=$(credential_digest)
assert_eq "the live credential survived a second restart unchanged" "$after_second" "$rotated"

perms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%g:%a:%h:%F' /var/lib/dekopon/chatgpt/chatgpt-auth.json")
assert_eq "permissions after the daemon's own write and two restarts" \
  "$perms" "65533:65533:600:1:regular file"

echo
echo "==> (g) the gated re-seed does overwrite"
render_init "$work/init-reseed.sh" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth \
  --set gateway.chatgpt.reseed=true
run_init "$work/init-reseed.sh"
after_reseed=$(credential_digest)
assert_eq "reseed=true discarded the live credential and restored the seed" \
  "$after_reseed" "$source_digest"

echo
echo "==> (h) provider storage: retained separate claim, broker-only"
render_init "$work/init-storage.sh" \
  --set providerStorage.enabled=true
reset_mounts
run_init "$work/init-storage.sh"
root_perms=$(docker run --rm --platform "$platform" -v "${resource}-storage":/s "$busybox" \
  sh -c "stat -c '%u:%g:%a:%F' /s")
assert_eq "provider storage root permissions" "$root_perms" "65532:65532:700:directory"
# A restart copy never clears provider data.
docker run --rm --platform "$platform" -v "${resource}-storage":/s "$busybox" \
  sh -c 'printf retained > /s/sentinel'
run_init "$work/init-storage.sh"
retained=$(docker run --rm --platform "$platform" -v "${resource}-storage":/s "$busybox" \
  sh -c 'cat /s/sentinel && rm /s/sentinel')
assert_eq "provider storage survives a restart copy" "$retained" "retained"

# Valid gateway render must not mount privileged storage.
helm template dekopon "$chart_dir" -f "$values" \
  --set providerStorage.enabled=true > "$work/storage-render.yaml"
python_check='import yaml,sys
for d in yaml.safe_load_all(sys.stdin):
  if not d or d.get("kind") != "Deployment": continue
  containers=d["spec"]["template"]["spec"].get("containers",[])
  gateway=next(c for c in containers if c["name"]=="gateway")
  names={m["name"] for m in gateway.get("volumeMounts",[])}
  assert "provider-storage" not in names, names'
if python3 -c 'import yaml' 2>/dev/null; then
  python3 -c "$python_check" < "$work/storage-render.yaml"
else
  docker run --rm -i -e PROG="$python_check" "$python_image" \
    sh -c 'pip install --quiet --disable-pip-version-check pyyaml >/dev/null 2>&1; exec python3 -c "$PROG"' \
    < "$work/storage-render.yaml"
fi
echo "PASS gateway does not mount provider storage"

if helm template collision "$chart_dir" \
  --set providerStorage.enabled=true \
  --set providerStorage.existingClaim=shared \
  --set state.existingClaim=shared >/dev/null 2>&1; then
  echo "FAIL exact state/provider storage claim collision rendered" >&2
  exit 1
fi
echo "PASS exact state/provider storage claim collision is rejected"

if helm template overlap "$chart_dir" \
  --set providerStorage.enabled=true \
  --set providerStorage.rootPath=/etc/dekopon >/dev/null 2>&1; then
  echo "FAIL provider storage mount shadowed the copied configuration mount" >&2
  exit 1
fi
echo "PASS provider storage mount paths cannot shadow chart-owned mounts"

if helm template overlap-source "$chart_dir" \
  --set providerStorage.enabled=true \
  --set providerStorage.rootPath=/dekopon-source >/dev/null 2>&1; then
  echo "FAIL provider storage root shadowed the projected configuration source" >&2
  exit 1
fi
echo "PASS provider storage paths cannot shadow projected init sources"

if helm template normalized-collision "$chart_dir" \
  --set providerStorage.enabled=true \
  --set-string 'paths.configDir=/var/lib//dekopon-provider-storage' >/dev/null 2>&1; then
  echo "FAIL a non-canonical chart path bypassed provider-storage mount collision checks" >&2
  exit 1
fi
echo "PASS all chart paths reject repeated-slash aliases before collision comparison"

if helm template packaged-provider-collision "$chart_dir" \
  --set providerStorage.enabled=true \
  --set providerStorage.rootPath=/opt/dekopon/optional-providers >/dev/null 2>&1; then
  echo "FAIL provider storage shadowed the packaged optional memory provider" >&2
  exit 1
fi
echo "PASS provider storage cannot shadow image-owned provider directories"

if helm template dot-root "$chart_dir" \
  --set providerStorage.enabled=true \
  --set providerStorage.rootPath=/var/lib/dekopon/../provider-storage >/dev/null 2>&1; then
  echo "FAIL provider storage root accepted a parent segment" >&2
  exit 1
fi
echo "PASS provider storage root rejects dot segments"

if helm template unsafe-storage-path "$chart_dir" \
  --set providerStorage.enabled=true \
  --set-string 'providerStorage.rootPath=/var/lib/bad;touch-bad' >/dev/null 2>&1; then
  echo "FAIL provider storage root accepted shell-active path text" >&2
  exit 1
fi
echo "PASS provider storage paths are safe shell and mount segments"

claim_perms=$(docker run --rm --platform "$platform" -v "${resource}-state":/s "$busybox" \
  sh -c "stat -c '%u:%g:%a:%F' /s")
assert_eq "neither daemon owns or traverses the claim root" "$claim_perms" "0:0:700:directory"

echo "==> distinct-UID processes against the rendered permission layout"
docker run --rm --platform "$platform" -v "${resource}-gateway-etc":/s "$busybox" sh -c '
  mkdir -p /s/..generation
  printf "gateway fixture\n" > /s/..generation/gatewayd.yaml
  chmod 0444 /s/..generation/gatewayd.yaml
  ln -s ..generation /s/..data
  ln -s ..data/gatewayd.yaml /s/gatewayd.yaml'
docker run --rm -i --platform "$platform" --user 0:0 \
  --cap-drop=ALL --cap-add=SETUID --cap-add=SETGID \
  --security-opt=no-new-privileges --read-only \
  -v "${resource}-etc":/etc/dekopon:ro -v "${resource}-gateway-etc":/etc/dekopon-gateway:ro \
  -v "${resource}-live":/etc/dekopon/.@live:ro \
  -v "${resource}-run":/run/dekopon \
  --mount "type=volume,src=${resource}-state,dst=/gateway-state,volume-subpath=chatgpt" \
  -v "${resource}-storage":/var/lib/dekopon-provider-storage \
  -v "${resource}-assets":/var/lib/dekopon-assets \
  "$python_image" python3 - < "$chart_dir/ci/check-ipc-layout.py"

# Missing/mismatched inline server pins cannot fall back to the gateway euid.
for pin in absent 65533; do
  python3 - "$values" "$work/bad-pin.yaml" "$pin" <<'PIN'
import sys
text = open(sys.argv[1]).read()
text = text.replace("        serverUid: 65532\n", "" if sys.argv[3] == "absent" else "        serverUid: 65533\n")
open(sys.argv[2], "w").write(text)
PIN
  if helm template bad-pin "$chart_dir" -f "$work/bad-pin.yaml" > /dev/null 2> "$work/pin.err"; then
    echo "FAIL invalid gateway server pin rendered" >&2
    exit 1
  fi
  grep -q 'explicitly pin broker.serverUid: 65532' "$work/pin.err"
  echo "PASS refused $pin gateway server pin"
done

# Changing one UID or widening credential groups cannot silently remove the boundary.
for argument in podSecurityContext.runAsUser=65533 podSecurityContext.runAsGroup=65533 \
  podSecurityContext.fsGroup=65534 'podSecurityContext.supplementalGroups[0]=65532'; do
  if helm template unsafe "$chart_dir" -f "$values" \
    --set gateway.chatgpt.enabled=true --set gateway.chatgpt.existingSecret=seed \
    --set "$argument" > /dev/null 2> "$work/refused.err"; then
    echo "FAIL unsafe isolation option rendered: $argument" >&2
    exit 1
  fi
  echo "PASS refused $argument"
done

# --------------------------------------------------------------------------------------------
# Part 3: the broker's own ChatGPT credential — a second, independent token family
# --------------------------------------------------------------------------------------------
echo
echo "==> (i) broker ChatGPT credential: cold start, then seed-once across a rotation"
render_init "$work/init-broker-chatgpt.sh" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth \
  --set broker.chatgpt.enabled=true \
  --set broker.chatgpt.existingSecret=dekopon-chatgpt-auth-broker
reset_mounts
run_init "$work/init-broker-chatgpt.sh"

docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%n  uid=%u gid=%g mode=%a links=%h %F' /var/lib/dekopon/broker-chatgpt /var/lib/dekopon/broker-chatgpt/chatgpt-auth.json"

broker_seeded=$(broker_credential_digest)
broker_source_digest=$(docker run --rm --platform "$platform" -v "${resource}-src":/s "$busybox" \
  sh -c 'sha256sum /s/broker-chatgpt-auth.json | cut -d" " -f1' | tr -d '[:space:]')
assert_eq "the broker credential was seeded from its own Secret" \
  "$broker_seeded" "$broker_source_digest"

# The two families must be separate documents in separate directories. A shared file would have
# both daemons spending one rotating refresh token, which revokes the family for both.
gateway_seeded=$(credential_digest)
if [ "$gateway_seeded" = "$broker_seeded" ]; then
  echo "FAIL both families were seeded from the same document" >&2
  exit 1
fi
echo "PASS the two ChatGPT families are separate documents"

perms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%g:%a:%h:%F' /var/lib/dekopon/broker-chatgpt/chatgpt-auth.json")
assert_eq "broker credential file permissions" "$perms" "65532:65532:600:1:regular file"
dperms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%a:%F' /var/lib/dekopon/broker-chatgpt")
assert_eq "broker credential directory permissions" "$dperms" "65532:700:directory"

echo
echo "==> (j) dekopon-brokerd's own startup checks on the authFile, as UID 65532"
cat > "$work/broker-auth-check.py" <<'AUTHCHECK'
import os, stat, sys
path = "/var/lib/dekopon/broker-chatgpt/chatgpt-auth.json"
euid = os.geteuid()
fail = []
def ok(c, m):
    print(("PASS " if c else "FAIL ") + m)
    if not c:
        fail.append(m)

# read_trusted_file(.., FileTier::Private, ..): regular, owner, mode & 0o077 == 0, one link,
# opened O_NOFOLLOW.
fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
st = os.fstat(fd)
os.close(fd)
ok(stat.S_ISREG(st.st_mode) and st.st_uid == euid and (st.st_mode & 0o077) == 0
   and st.st_nlink == 1,
   f"authFile uid={st.st_uid} mode={oct(st.st_mode & 0o7777)} nlink={st.st_nlink}")

# The parent must be owner-only AND writable: a rotated credential is persisted by creating a
# sibling temporary file and renaming it over the target.
parent = os.path.dirname(path)
pst = os.lstat(parent)
ok(stat.S_ISDIR(pst.st_mode) and pst.st_uid == euid and (pst.st_mode & 0o077) == 0
   and (pst.st_mode & 0o200) != 0,
   f"authFile parent {parent} uid={pst.st_uid} mode={oct(pst.st_mode & 0o7777)}")
print()
print("FAILURES:", len(fail))
sys.exit(1 if fail else 0)
AUTHCHECK
run_as_runtime "$work/broker-auth-check.py"

echo
echo "==> (k) the broker rotates it, and the seed survives every restart afterwards"
cat > "$work/broker-rotate.py" <<'ROTATE'
import json, os
path = "/var/lib/dekopon/broker-chatgpt/chatgpt-auth.json"
temporary = os.path.splitext(path)[0] + f".tmp-{os.getpid()}"
fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w") as handle:
    json.dump({"refresh": "BROKER-ROTATED-REFRESH-TOKEN", "expires_at": 1}, handle)
    handle.write("\n")
    handle.flush()
    os.fsync(handle.fileno())
os.replace(temporary, path)
st = os.lstat(path)
assert st.st_uid == os.geteuid() and (st.st_mode & 0o077) == 0 and st.st_nlink == 1, st
print(f"PASS the broker wrote a temp sibling and renamed it over the target as uid {os.geteuid()}")
ROTATE
run_as_runtime "$work/broker-rotate.py"

broker_rotated=$(broker_credential_digest)
if [ "$broker_rotated" = "$broker_seeded" ]; then
  echo "FAIL rotation did not change the file; the rest of this test would be meaningless" >&2
  exit 1
fi
docker volume rm -f "${resource}-etc" "${resource}-run" >/dev/null
docker volume create "${resource}-etc" >/dev/null
docker volume create "${resource}-run" >/dev/null
docker run --rm --platform "$platform" -v "${resource}-etc":/a -v "${resource}-run":/b "$busybox" \
  sh -c 'chmod 0777 /a /b; chown 0:0 /a /b'
run_init "$work/init-broker-chatgpt.sh"
assert_eq "the broker's live credential survived a restart unchanged" \
  "$(broker_credential_digest)" "$broker_rotated"
assert_eq "the gateway's live credential is untouched by the broker's seed" \
  "$(credential_digest)" "$gateway_seeded"

echo
echo "==> (l) the broker's gated re-seed overwrites only its own family"
render_init "$work/init-broker-reseed.sh" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth \
  --set broker.chatgpt.enabled=true \
  --set broker.chatgpt.existingSecret=dekopon-chatgpt-auth-broker \
  --set broker.chatgpt.reseed=true
run_init "$work/init-broker-reseed.sh"
assert_eq "broker.chatgpt.reseed=true restored the broker seed" \
  "$(broker_credential_digest)" "$broker_source_digest"
assert_eq "broker.chatgpt.reseed left the gateway family alone" \
  "$(credential_digest)" "$gateway_seeded"

echo
echo "==> (m) the broker credential is reachable by the broker and by nothing else"
render "$work/broker-chatgpt-render.yaml" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth \
  --set broker.chatgpt.enabled=true \
  --set broker.chatgpt.existingSecret=dekopon-chatgpt-auth-broker
mount_check='import yaml,sys
BROKER="/var/lib/dekopon/broker-chatgpt"
STATE="/var/lib/dekopon"
for d in yaml.safe_load_all(sys.stdin):
  if not d or d.get("kind") != "Deployment": continue
  spec=d["spec"]["template"]["spec"]
  gateway=next(c for c in spec["containers"] if c["name"]=="gateway")
  paths={m["mountPath"] for m in gateway.get("volumeMounts",[])}
  assert BROKER not in paths, paths
  assert STATE not in paths, ("the gateway must never mount the whole claim", paths)
  broker=next(c for c in spec["initContainers"] if c["name"]=="broker")
  broker_paths={m["mountPath"] for m in broker.get("volumeMounts",[])}
  assert STATE not in broker_paths, ("the broker must never mount the whole claim", broker_paths)
  # The credential directory is the only view of the claim the broker has: its own subPath mount at
  # the path the init container seeded.
  assert BROKER in broker_paths, broker_paths
  init=spec["initContainers"][0]
  assert BROKER in init["args"][0], "the init container must seed the broker credential"'
python_yaml "$mount_check" "$work/broker-chatgpt-render.yaml"
echo "PASS the broker reaches its credential through its own subPath mount; the gateway has neither"

if helm template shared-subdir "$chart_dir" -f "$values" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth \
  --set broker.chatgpt.enabled=true \
  --set broker.chatgpt.existingSecret=dekopon-chatgpt-auth-broker \
  --set broker.chatgpt.subdir=chatgpt >/dev/null 2>&1; then
  echo "FAIL two token families rendered into one directory" >&2
  exit 1
fi
echo "PASS the two ChatGPT families cannot share a directory"

# --------------------------------------------------------------------------------------------
# Part 4: the managed provider set — a broker-only subPath view of the claim
# --------------------------------------------------------------------------------------------
echo
echo "==> (n) the init container creates the provider-set subtree and hands it to the broker UID"
render_init "$work/init-provider-set.sh" --set broker.providerSet.enabled=true
reset_mounts
run_init "$work/init-provider-set.sh"
set_perms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%g:%a:%F' /var/lib/dekopon/providers")
assert_eq "provider-set directory permissions" "$set_perms" "65532:65532:700:directory"

# What the operator's `dekopon-brokerd provider sync` leaves behind, written as the UID that Job
# runs as. The chart must never clear it and must never have to touch it again.
on_state <<'EOF'
set -eu
umask 077
mkdir -p /var/lib/dekopon/providers/store/blobs/sha256
printf 'apiVersion: dekopon.dev/provider-lock/v1alpha1\nproviders: []\n' > /var/lib/dekopon/providers/providers.lock.yaml
printf 'component\n' > /var/lib/dekopon/providers/store/blobs/sha256/deadbeef.wasm
chown -R 65532:65532 /var/lib/dekopon/providers
chmod 0600 /var/lib/dekopon/providers/providers.lock.yaml /var/lib/dekopon/providers/store/blobs/sha256/deadbeef.wasm
EOF
run_init "$work/init-provider-set.sh"
survived=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c 'cat /var/lib/dekopon/providers/store/blobs/sha256/deadbeef.wasm')
assert_eq "a synced blob survives a restart copy" "$survived" "component"
set_perms=$(docker run --rm --platform "$platform" -v "${resource}-state":/var/lib/dekopon "$busybox" \
  sh -c "stat -c '%u:%g:%a:%F' /var/lib/dekopon/providers/store")
assert_eq "the chown is not recursive and leaves the store alone" "$set_perms" "65532:65532:700:directory"

echo
echo "==> (o) UID 65532 reads the lock and the store through the broker's own subPath mount"
cat > "$work/provider-set-check.py" <<'SETCHECK'
import os, stat, sys
root = "/var/lib/dekopon/providers"
euid = os.geteuid()
fail = []
def ok(c, m):
    print(("PASS " if c else "FAIL ") + m)
    if not c:
        fail.append(m)

# load_lock: a regular file this UID owns, opened O_NOFOLLOW.
fd = os.open(f"{root}/providers.lock.yaml", os.O_RDONLY | os.O_NOFOLLOW)
st = os.fstat(fd)
os.close(fd)
ok(stat.S_ISREG(st.st_mode) and st.st_uid == euid and (st.st_mode & 0o077) == 0,
   f"lock uid={st.st_uid} mode={oct(st.st_mode & 0o7777)}")

# ProviderStore::open -> validate_directory(.., private): the store and both blob directories.
for relative in ("store", "store/blobs", "store/blobs/sha256"):
    dst = os.lstat(f"{root}/{relative}")
    ok(stat.S_ISDIR(dst.st_mode) and dst.st_uid == euid and (dst.st_mode & 0o077) == 0,
       f"{relative} uid={dst.st_uid} mode={oct(dst.st_mode & 0o7777)}")

# validate_ancestors: every ancestor is a directory that is not group- or world-writable unless it
# is sticky. This is what a fresh root-owned 0777 local-path volume fails.
path = root
while True:
    ast = os.lstat(path)
    ok(stat.S_ISDIR(ast.st_mode) and ((ast.st_mode & 0o022) == 0 or (ast.st_mode & 0o1000) != 0),
       f"ancestor {path} mode={oct(ast.st_mode & 0o7777)}")
    if path == "/":
        break
    path = os.path.dirname(path) or "/"
print()
print("FAILURES:", len(fail))
sys.exit(1 if fail else 0)
SETCHECK
docker run --rm -i --platform "$platform" --user 65532:65532 --cap-drop=ALL \
  --security-opt=no-new-privileges \
  --mount "type=volume,src=${resource}-state,dst=/var/lib/dekopon/providers,volume-subpath=providers" \
  "$python_image" python3 - < "$work/provider-set-check.py"

echo
echo "==> (p) the broker reaches it through its own subPath mount; the gateway has neither it nor the claim"
render "$work/provider-set-render.yaml" \
  --set broker.providerSet.enabled=true \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth
cat > "$work/provider-set-mounts.py" <<'SETMOUNTS'
import yaml, sys
SET = "/var/lib/dekopon/providers"
STATE = "/var/lib/dekopon"
for document in yaml.safe_load_all(sys.stdin):
    if not document or document.get("kind") != "Deployment":
        continue
    spec = document["spec"]["template"]["spec"]
    gateway = next(c for c in spec["containers"] if c["name"] == "gateway")
    gateway_paths = {m["mountPath"] for m in gateway.get("volumeMounts", [])}
    assert SET not in gateway_paths, gateway_paths
    assert STATE not in gateway_paths, ("the gateway must never mount the whole claim", gateway_paths)
    inits = spec["initContainers"]
    assert [c["name"] for c in inits] == ["prepare-files", "precompile", "broker"]
    precompile, broker = inits[1:]
    assert precompile["image"] == broker["image"]
    assert precompile["imagePullPolicy"] == broker["imagePullPolicy"]
    assert precompile["command"] == ["dekopon-brokerd"]
    assert precompile["args"] == [
        "provider", f"--lock-file={SET}/providers.lock.yaml", f"--store={SET}/store",
        "--output=json", "precompile",
    ]
    assert precompile["securityContext"] == broker["securityContext"]
    assert precompile["securityContext"]["runAsUser"] == precompile["securityContext"]["runAsGroup"] == 65532
    assert precompile["resources"] == broker["resources"]
    assert precompile["volumeMounts"] == [{"name":"state", "mountPath":SET, "subPath":"providers"}]
    broker_paths = {m["mountPath"] for m in broker["volumeMounts"]}
    assert STATE not in broker_paths, ("the broker must never mount the whole claim", broker_paths)
    mount = next(m for m in broker["volumeMounts"] if m["mountPath"] == SET)
    assert mount["name"] == "state" and mount["subPath"] == "providers", mount
    # The directory is the init container's to create and own; nothing else may write it.
    init = spec["initContainers"][0]
    assert init["name"] == "prepare-files", init["name"]
    assert 'chown "$uid:$gid" "' + SET + '"' in init["args"][0]
    assert 'chmod 0700 "' + SET + '"' in init["args"][0]
SETMOUNTS
python_yaml "$(cat "$work/provider-set-mounts.py")" "$work/provider-set-render.yaml"
echo "PASS the provider set is broker-only and the init container owns it"

if helm template shared-set "$chart_dir" -f "$values" \
  --set gateway.chatgpt.enabled=true \
  --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth \
  --set broker.providerSet.enabled=true \
  --set broker.providerSet.subdir=chatgpt >/dev/null 2>&1; then
  echo "FAIL the provider set rendered into the gateway's credential directory" >&2
  exit 1
fi
echo "PASS the provider set cannot claim the gateway's credential directory"

refuse_config_check() {
  local key="$1"; shift
  local with
  for with in without with; do
    local check=()
    if [ "$with" = with ]; then
      check=(--set configCheck.enabled=true --set configCheck.broker.configMap=candidate-broker)
    fi
    if out=$(helm template refuse-check "$chart_dir" -f "$values" --set state.existingClaim=refuse-state \
      "$@" --set "$key=config-check" "${check[@]}" 2>&1); then
      echo "FAIL $key=config-check rendered ($with configCheck.enabled)" >&2
      exit 1
    fi
    if ! grep -q "$key must not be config-check, the broker config-check directory" <<<"$out"; then
      echo "FAIL $key=config-check was refused for another reason ($with configCheck.enabled): $out" >&2
      exit 1
    fi
  done
  echo "PASS $key cannot be config-check"
}
refuse_config_check broker.providerSet.subdir --set broker.providerSet.enabled=true
refuse_config_check gateway.journal.subdir --set gateway.journal.enabled=true --set gateway.assets.enabled=true
refuse_config_check gateway.wakes.subdir --set gateway.wakes.enabled=true
refuse_config_check broker.oauth2Records.subdir
refuse_config_check gateway.chatgpt.subdir --set gateway.chatgpt.enabled=true --set gateway.chatgpt.existingSecret=dekopon-chatgpt-auth
refuse_config_check broker.chatgpt.subdir --set broker.chatgpt.enabled=true --set broker.chatgpt.existingSecret=dekopon-broker-chatgpt-auth

if helm template shadow-set "$chart_dir" -f "$values" \
  --set broker.providerSet.enabled=true \
  --set broker.providerSet.mountPath=/etc/dekopon >/dev/null 2>&1; then
  echo "FAIL the provider-set mount shadowed the copied configuration mount" >&2
  exit 1
fi
echo "PASS the provider-set mount cannot shadow another of the broker's mounts"

echo
echo "==> (q) the config-check hook hands dekopon-brokerd check a provider set it accepts, as UID 65532"
for suffix in check check-broker-src check-set-src; do
  v="${resource}-${suffix}"
  if docker volume inspect "$v" >/dev/null 2>&1; then
    echo "refusing preexisting test volume: $v" >&2
    exit 1
  fi
  echo "$v" >> "$work/volumes"
  docker volume create "$v" >/dev/null
done
docker run --rm --platform "$platform" -v "${resource}-check-broker-src:/b" -v "${resource}-check-set-src:/p" \
  "$busybox" sh -c '
  set -eu
  for d in /b /p; do mkdir "$d/..fixture"; ln -s ..fixture "$d/..data"; done
  cat > /b/..fixture/broker.yaml <<YAML
apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: /run/dekopon/broker.sock
providerSet:
  lockPath: /var/lib/dekopon/config-check/providers.lock.yaml
  storePath: /var/lib/dekopon/config-check/store
storage:
  rootPath: /var/lib/dekopon-provider-storage
  maxRootBytes: 2147483648
  maxNamespaces: 4096
  maxNamespaceBytes: 67108864
  maxFilesPerNamespace: 64
  maxFileBytes: 16777216
  maxOpenHandles: 256
  maxHandlesPerInvocation: 32
  maxHostCallsPerInvocation: 4096
  maxReadBytesPerCall: 262144
  maxReadBytesPerInvocation: 16777216
  maxWriteBytesPerCall: 16777216
  maxWriteBytesPerInvocation: 16777216
  maxEntropyBytesPerCall: 256
  maxEntropyBytesPerInvocation: 4096
  lockTimeoutMs: 5000
  finalizationBudgetMs: 5000
  maxActiveInvocations: 64
  startupMaxEntries: 100000
YAML
  printf "apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: ghcr.io/dekopon-agents/provider-date@sha256:f67568692751c4d42b23afadb5b66844b026c4c596d8d9423b70cb3b9f1c66f9\n" > /p/..fixture/providers.yaml
  chmod 0444 /b/..fixture/broker.yaml
  chmod 0400 /p/..fixture/providers.yaml
  ln -s ..data/broker.yaml /b/broker.yaml
  ln -s ..data/providers.yaml /p/providers.yaml'
render "$work/config-check-render.yaml" \
  --set configCheck.enabled=true \
  --set configCheck.broker.configMap=dekopon-check-broker-d \
  --set configCheck.broker.providerSetConfigMap=dekopon-check-config \
  --set state.existingClaim=dekopon-state
cat > "$work/config-check-extract.py" <<'CHECKEXTRACT'
import yaml, sys
job = next(d for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "Job" and d["metadata"]["name"].endswith("-config-check"))
pod = job["spec"]["template"]["spec"]
init = pod["initContainers"][0]
assert init["name"] == "prepare-candidate", init["name"]
assert init["command"] == ["/bin/sh", "-c"]
assert init["securityContext"] == {
    "runAsUser": 0, "runAsGroup": 0, "runAsNonRoot": False,
    "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
    "seccompProfile": {"type": "RuntimeDefault"},
    "capabilities": {"drop": ["ALL"], "add": ["CHOWN", "FOWNER"]}}
assert pod["securityContext"]["runAsUser"] == pod["securityContext"]["runAsGroup"] == 65532
assert pod["securityContext"]["supplementalGroups"] == [65534]
assert {m["name"]: m["mountPath"] for m in init["volumeMounts"]} == {
    "check": "/check", "tmp": "/tmp",
    "provider-set-source": "/source/provider-set", "state": "/var/lib/dekopon"}
assert "chmod 1777 /tmp" in init["args"][0]
assert next(v for v in pod["volumes"] if v["name"] == "tmp")["emptyDir"] == {}
broker = next(c for c in pod["containers"] if c["name"] == "check-broker")
assert {"name": "broker-source", "mountPath": "/check/broker.d", "readOnly": True} in broker["volumeMounts"]
assert any(m["name"] == "tmp" and m["mountPath"] == "/tmp" for m in broker["volumeMounts"])
assert broker["command"] == ["dekopon-brokerd"] and broker["args"][0:2] == ["check", "/check/broker.d"]
assert broker["securityContext"]["runAsUser"] == broker["securityContext"]["runAsGroup"] == 65532
assert broker["securityContext"]["capabilities"] == {"drop": ["ALL"]}
assert broker["securityContext"]["readOnlyRootFilesystem"]
assert not broker["securityContext"]["allowPrivilegeEscalation"]
flag = next(a for a in broker["args"] if a.startswith("--provider-set="))
sys.stdout.write(flag.split("=", 1)[1] + "\n" + init["args"][0])
CHECKEXTRACT
python_yaml "$(cat "$work/config-check-extract.py")" "$work/config-check-render.yaml" > "$work/config-check-out"
provider_set=$(head -n 1 "$work/config-check-out")
tail -n +2 "$work/config-check-out" > "$work/config-check-init.sh"
# /dev/shm is the Docker host's tmpfs. A unique bind mount keeps the same initially
# non-sticky scratch directory across separate init and broker containers.
docker run --rm --platform "$platform" -v /dev/shm:/host-shm "$busybox" \
  sh -c 'mkdir -m 0777 "$1"; test "$(stat -c %a "$1")" = 777' sh "/host-shm/$resource"
docker run --rm --platform "$platform" \
  --user 0:0 --group-add=65534 --cap-drop=ALL --cap-add=CHOWN --cap-add=FOWNER \
  --security-opt=no-new-privileges --read-only \
  -v "${resource}-check":/check \
  -v "${resource}-check-set-src":/source/provider-set:ro \
  -v "${resource}-state":/var/lib/dekopon \
  --mount "type=bind,source=/dev/shm/$resource,target=/tmp" \
  "$busybox" /bin/sh -c "$(cat "$work/config-check-init.sh")"
docker run --rm --platform "$platform" -v /dev/shm:/host-shm "$busybox" \
  sh -c 'test "$(stat -c %a "$1")" = 1777' sh "/host-shm/$resource"
docker run --rm --platform "$platform" \
  --user 65532:65532 --group-add=65534 --cap-drop=ALL \
  --security-opt=no-new-privileges --read-only \
  -v "${resource}-check":/check:ro \
  -v "${resource}-check-broker-src":/check/broker.d:ro \
  --mount "type=volume,source=${resource}-state,target=/var/lib/dekopon/config-check,volume-subpath=config-check" \
  --mount "type=bind,source=/dev/shm/$resource,target=/tmp" \
  --mount "type=bind,source=$broker_binary,target=/usr/local/bin/dekopon-brokerd,readonly" \
  --entrypoint dekopon-brokerd "$runtime_base" check /check/broker.d \
    --provider-set=/check/provider-set/providers.yaml --store=/var/lib/dekopon/config-check --output=json
# provider_manager::read_secure_file: validate_file_parent, then the file itself, O_NOFOLLOW.
cat > "$work/config-check-set.py" <<'CHECKSET'
import os, stat, sys
path = os.environ["PROVIDER_SET"]
euid = os.geteuid()
parent = os.path.realpath(os.path.dirname(path))
pst = os.lstat(parent)
assert stat.S_ISDIR(pst.st_mode) and pst.st_uid == euid and (pst.st_mode & 0o022) == 0, \
    f"provider directory is not protected and owned by this UID: {parent} uid={pst.st_uid} mode={oct(pst.st_mode & 0o7777)}"
ancestor = os.path.dirname(parent)
while True:
    ast = os.lstat(ancestor)
    assert stat.S_ISDIR(ast.st_mode) and ((ast.st_mode & 0o022) == 0 or (ast.st_mode & 0o1000) != 0), \
        f"ancestor {ancestor} mode={oct(ast.st_mode & 0o7777)}"
    if ancestor == "/":
        break
    ancestor = os.path.dirname(ancestor)
fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
fst = os.fstat(fd)
os.close(fd)
assert stat.S_ISREG(fst.st_mode) and fst.st_uid == euid and (fst.st_mode & 0o002) == 0, \
    f"{path} uid={fst.st_uid} mode={oct(fst.st_mode & 0o7777)}"
print(f"PASS {path} and {parent} are owned by {euid} and not writable by others")
CHECKSET
docker run --rm -i --platform "$platform" --user 65532:65532 --cap-drop=ALL \
  --security-opt=no-new-privileges -e PROVIDER_SET="$provider_set" \
  -v "${resource}-check":/check:ro \
  "$python_image" python3 - < "$work/config-check-set.py"

# --------------------------------------------------------------------------------------------
# Part 5: broker private files, copied into a broker-owned 0700 directory
# --------------------------------------------------------------------------------------------
echo
echo "==> (r) broker.privateFiles: cold start, then an in-place restart over the handed-over directory"
render_init "$work/init-private.sh" \
  --set 'broker.privateFiles[0].file=app-key.pem' \
  --set 'broker.privateFiles[0].existingSecret=app-key' \
  --set 'broker.privateFiles[0].existingSecretKey=key'
reset_mounts
run_init "$work/init-private.sh"
run_init "$work/init-private.sh"
private_perms=$(docker run --rm --platform "$platform" -v "${resource}-etc":/etc/dekopon "$busybox" \
  sh -c "stat -c '%u:%g:%a:%F' /etc/dekopon/private; stat -c '%u:%g:%a:%h:%F' /etc/dekopon/private/app-key.pem")
assert_eq "private directory and file permissions" "$private_perms" \
  "$(printf '65532:65532:700:directory\n65532:65532:600:1:regular file')"
private_source=$(docker run --rm --platform "$platform" -v "${resource}-src":/s "$busybox" \
  sh -c 'sha256sum /s/private-app-key.pem | cut -d" " -f1' | tr -d '[:space:]')
private_copy=$(docker run --rm --platform "$platform" --user 65532:65532 --cap-drop=ALL \
  --security-opt=no-new-privileges -v "${resource}-etc":/etc/dekopon "$busybox" \
  sh -c 'sha256sum /etc/dekopon/private/app-key.pem | cut -d" " -f1' | tr -d '[:space:]')
assert_eq "UID 65532 reads the copied private file" "$private_copy" "$private_source"

echo "==> render live gateway projections"
python3 "$chart_dir/ci/test-live-sources.py"
echo "PASS gateway source mounts are live, read-only and isolated"

echo
echo "OK: every tier satisfied; both ChatGPT families are seed-once, separate, and reach only their own daemon; provider storage is retained, separate, and broker-only; the managed provider set is broker-only, owned by 65532, and survives a restart; broker private files are copied into a 65532-owned 0700 directory."
