"""Time disjoint Cargo targets in place. Temporary experiment, never merge."""
import hashlib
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
    command = [*cargo, "-p", "dekopon-gatewayd", "--lib", "--"]
    def part(name):
        return int(hashlib.sha256(name.encode()).hexdigest(), 16) % 6
    discovered = subprocess.check_output([*command, "--list"], text=True)
    names = [s.rsplit(": ", 1)[0] for s in discovered.splitlines() if s.endswith((": test", ": benchmark"))]
    batch = [n for n in names if part(n) == int(group[-1])]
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
