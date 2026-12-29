#!/usr/bin/env python3
import json
import subprocess
from pathlib import Path

CHART = Path(__file__).resolve().parents[1]
BASE = [
    "--set", "state.existingClaim=dekopon-state",
    "--set", "broker.providerSet.enabled=true",
    "--set", "broker.providerSync.enabled=true",
    "--set", "broker.providerSync.configMap=providers",
]


def sync_args():
    rendered = subprocess.run(
        ["helm", "template", "dekopon", str(CHART), *BASE],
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


if __name__ == "__main__":
    assert sync_args()[-1] == "sync"
    print("The provider sync hook runs sync.")
