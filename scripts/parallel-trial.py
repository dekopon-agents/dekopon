"""Time disjoint Cargo targets in place. Temporary experiment, never merge."""
import os
from pathlib import Path
import json
import subprocess
import sys

group = sys.argv[1]
cargo = ["cargo", "test", "--locked", "--all-features"]
if group == "docs":
    subprocess.run([*cargo, "--workspace", "--doc"], check=True)
elif group == "libraries":
    subprocess.run([*cargo, "--workspace", "--exclude", "dekopon-gatewayd", "--lib", "--bins"], check=True)
elif group.startswith("part"):
    # Keep one process for hundreds of cases. --exact prevents prefix overlaps.
    # Match the SDK feature union of workspace --all-features.
    built = subprocess.check_output([*cargo, "-p", "dekopon-gatewayd", "-p", "dekopon-provider-sdk",
                                     "--lib", "--no-run", "--message-format=json-render-diagnostics"], text=True)
    records = [json.loads(line) for line in built.splitlines()]
    binary, = [r["executable"] for r in records if r.get("executable") and r["target"]["name"] == "dekopon_gatewayd"]
    command = [binary]
    import runpy
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]))
    gateway, = [pkg for pkg in metadata["packages"] if pkg["name"] == "dekopon-gatewayd"]
    os.environ.update(runpy.run_path("scripts/shard-tests.py")["package_environment"](gateway))
    root = Path.cwd()
    os.environ.update(CARGO_MANIFEST_DIR=str(root / "crates/dekopon-gatewayd"),
                      CARGO_MANIFEST_PATH=str(root / "crates/dekopon-gatewayd/Cargo.toml"))
    os.chdir(root / "crates/dekopon-gatewayd")
    discovered = subprocess.check_output([*command, "--list"], text=True)
    names = [s.rsplit(": ", 1)[0] for s in discovered.splitlines() if s.endswith((": test", ": benchmark"))]
    times = json.loads((root / "scripts/trial-times.json").read_text())
    partitions = [[] for _ in range(6)]
    costs = [0] * len(partitions)
    for name in sorted(names, key=lambda n: (-times.get(n, 5), n)):
        index = costs.index(min(costs))
        partitions[index].append(name)
        costs[index] += times.get(name, 5)
    batch = partitions[int(group[-1])]
    if not batch or len(names) != len(set(names)):
        sys.exit("invalid test roster")
    result = subprocess.run([*command, "--exact", *batch], stdout=subprocess.PIPE, text=True)
    print(result.stdout)
    result.check_returncode()
    observed = [s[5:].rsplit(" ... ", 1)[0] for s in result.stdout.splitlines() if s.startswith("test ") and " ... " in s]
    if sorted(observed) != sorted(batch):
        sys.exit("wrong test partition")
    print(f"Verified {len(batch)} of {len(names)} gateway tests")
elif group == "gateway":
    subprocess.run([*cargo, "-p", "dekopon-gatewayd", "--bins", "--test", "gateway"], check=True)
else:
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--no-deps", "--format-version", "1"]))
    targets = {t["name"] for p in metadata["packages"] for t in p["targets"] if t["kind"] == ["test"] and t["test"]}
    def job(name):
        if name in {"gateway", "grammar", "integration"}:
            return name
        if name in {"host", "spans", "asset_regressions", "component_memo", "component_memo_disabled",
                    "gh_help", "cli", "scripts", "broker", "render", "streaming_wire", "typed_provider", "workspace"}:
            return "hosts"
        return "other"
    selected = [n for n in sorted(targets) if job(n) == group]
    if group == "hosts":
        # gh_help builds this binary. Never build it again inside a running test.
        os.environ["DEKOPON_TEST_BROKERD"] = str(Path.cwd() / "target/debug/dekopon-brokerd")
    if not selected:
        sys.exit("no targets")
    subprocess.run([*cargo, "--workspace", *(a for n in selected for a in ("--test", n))], check=True)
