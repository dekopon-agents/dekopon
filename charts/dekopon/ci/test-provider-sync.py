#!/usr/bin/env python3
import json
import re
import subprocess
from pathlib import Path

CHART = Path(__file__).resolve().parents[1]
BASE = [
    "--set", "state.existingClaim=dekopon-state",
    "--set", "broker.providerSet.enabled=true",
    "--set", "broker.providerSync.enabled=true",
    "--set", "broker.providerSync.configMap=providers",
]


def pod_id(*args):
    rendered = subprocess.run(
        ["helm", "template", "dekopon", str(CHART), *BASE, *args],
        text=True, capture_output=True, check=False,
    )
    assert rendered.returncode == 0, rendered.stderr
    parsed = subprocess.run(
        ["yq", "-o=json", "-I=0", "."],
        input=rendered.stdout, text=True, capture_output=True, check=False,
    )
    assert parsed.returncode == 0, parsed.stderr
    docs = [json.loads(line) for line in parsed.stdout.splitlines() if line.strip()]
    [job] = [d for d in docs if d["kind"] == "Job" and d["metadata"]["name"] == "dekopon-provider-sync"]
    [pod] = [d["spec"]["template"]["spec"] for d in docs if d["kind"] == "Deployment"]
    [sync] = [c for c in job["spec"]["template"]["spec"]["containers"] if c["name"] == "sync"]
    [broker] = [c for c in pod["containers"] + pod["initContainers"] if c["name"] == "broker"]
    assert sync["args"][-1] == "sync"
    assert sync["image"] == broker["image"]
    ids = []
    for container in (sync, broker):
        [value] = [e["value"] for e in container["env"] if e["name"] == "DEKOPON_POD_ID"]
        assert re.fullmatch("[0-9a-f]{16}", value)
        ids.append(value)
    assert ids[0] == ids[1]
    return ids[0]


if __name__ == "__main__":
    base = pod_id()
    assert pod_id("--set", "image.tag=next") != base
    assert pod_id("--set", "podAnnotations.restart=next") != base
    assert pod_id("--set", "broker.providerSync.configMap=providers-next") == base
    assert pod_id("-f", str(CHART / "ci/values-config-directory.yaml")) == base
    print("Provider sync and the broker share an id that follows the image and pod annotations.")
