import argparse
import os
import subprocess
import sys
from pathlib import Path

from classify_ci_changes import report


def last_finished(workflow: str) -> str:
    url = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/{workflow}/runs"
    finished = '.workflow_runs[] | select(.conclusion == "success" or .conclusion == "failure") | .head_sha'
    runs = subprocess.check_output(
        ["gh", "api", f"{url}?event=push&branch=main&status=completed&per_page=100", "--jq", finished],
        text=True,
        timeout=30,
    )
    return runs.partition("\n")[0]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("workflow")
    parser.add_argument("--summary-only", action="store_true")
    args = parser.parse_args()
    commits = subprocess.check_output(
        ["git", "rev-list", "--first-parent", "--max-count=101", "HEAD"], text=True
    ).splitlines()
    try:
        base = last_finished(args.workflow)
    except (OSError, subprocess.SubprocessError) as error:
        print(f"Could not read completed runs: {error}", file=sys.stderr)
        base = ""

    known = base in commits[1:]
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        if known:
            print(f"### Main commits since {base[:12]}\n", file=summary)
            commits = commits[:commits.index(base)]
        else:
            print("### Unknown baseline — full suite\n", file=summary)
            print("Recent main history (may include tested commits)\n", file=summary)
        for sha in reversed(commits):
            print(f"- {sha}", file=summary)

    if args.summary_only:
        return
    paths = None
    if known:
        try:
            paths = subprocess.check_output([
                "git", "log", "--first-parent", "--format=", "--name-only", "--no-renames", "-z", f"{base}..HEAD",
            ])
        except subprocess.CalledProcessError as error:
            print(f"Could not list changed paths: {error}", file=sys.stderr)
    report(paths)


if __name__ == "__main__":
    main()
