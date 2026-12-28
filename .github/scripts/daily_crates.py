import json
import re
import subprocess
from pathlib import Path
from urllib.request import Request, urlopen

from release_prep import VERSION

PLAN = Path(".github/release-crates.txt")


def gh(*args):
    return subprocess.check_output(["gh", *args], text=True, timeout=30)


def crates(plan):
    return [line for line in plan.splitlines() if line and not line.startswith("#")]


def published(crate, version):
    request = Request(
        f"https://index.crates.io/{crate[:2]}/{crate[2:4]}/{crate}",
        headers={"User-Agent": "dekopon-release-workflow"},
    )
    with urlopen(request, timeout=10) as index:
        return any(json.loads(line)["vers"] == version for line in index)


def daily_tag():
    releases = json.loads(gh(
        "release", "list", "--limit", "100", "--json", "tagName,isDraft,publishedAt",
    ))
    candidates = (
        release for release in releases
        if not release["isDraft"] and re.fullmatch(f"v{VERSION}", release["tagName"])
    )
    latest = max(candidates, key=lambda release: release["publishedAt"], default=None)
    if latest is None:
        return ""
    tag = latest["tagName"]
    plan = gh(
        "api", "-H", "Accept: application/vnd.github.raw+json",
        f"repos/{{owner}}/{{repo}}/contents/{PLAN}?ref={tag}",
    )
    names = crates(plan)
    if set(names) != set(crates(PLAN.read_text())):
        return ""
    return "" if all(published(name, tag[1:]) for name in names) else tag


if __name__ == "__main__":
    print(daily_tag())
