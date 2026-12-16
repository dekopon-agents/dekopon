#!/usr/bin/env python3
import json
import subprocess
from pathlib import Path

CHART = Path(__file__).resolve().parents[1]
APPROVAL = "sha256:" + "a" * 64
BASE = [
    "--set", "state.existingClaim=dekopon-state",
    "--set", "broker.providerSet.enabled=true",
    "--set", "broker.providerSync.enabled=true",
    "--set", "broker.providerSync.configMap=providers",
]


def sync_args(*args):
    rendered = subprocess.run(
        ["helm", "template", "dekopon", str(CHART), *BASE, *args],
        text=True, capture_output=True, check=False,
    )
    assert rendered.returncode == 0, rendered.stderr
    parsed = subprocess.run(
        ["yq", "-o=json", "-I=0", 'select(.kind == "Job" and .metadata.name == "dekopon-provider-sync")'],
        input=rendered.stdout, text=True, capture_output=True, check=False,
    )
    assert parsed.returncode == 0, parsed.stderr
    job = json.loads(parsed.stdout)
    [sync] = [c for c in job["spec"]["template"]["spec"]["containers"] if c["name"] == "sync"]
    return sync["args"]


def test_approval_follows_sync_only_when_set():
    unset = sync_args()
    assert unset[-1] == "sync"
    assert not any(arg.startswith("--accept-access-change") for arg in unset)
    assert sync_args("--set", "broker.providerSync.acceptAccessChange=") == unset
    for value in (APPROVAL, "review # note", "review: note"):
        assert sync_args("--set-string", f"broker.providerSync.acceptAccessChange={value}") == [
            *unset, f"--accept-access-change={value}",
        ], value


if __name__ == "__main__":
    test_approval_follows_sync_only_when_set()
    print("The provider sync hook passes an access-change approval only when one is set.")
