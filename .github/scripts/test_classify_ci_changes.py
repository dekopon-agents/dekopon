#!/usr/bin/env python3

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().with_name("classify_ci_changes.py")
EVERY = "rust build chart otel"

CASES = [
    # changed paths, the questions answered yes
    ("some/new-file", "rust"),
    ("Dockerfile", "rust"),
    ("ci/model_fixture.py", "rust"),
    ("ci/slack-questions-requirements.txt", "rust"),
    ("ci/slack_socket_fixture.py", "rust"),
    ("ci/test_slack_questions.py", "rust"),
    (".github/workflows/ci.yml", EVERY),
    (".github/scripts/classify_ci_changes.py", EVERY),
    ("README.md", ""),
    ("docs/design.md", ""),
    ("docs/authorization.md", "rust"),
    ("docs/diagram.svg", ""),
    ("LICENSE-MIT", ""),
    ("crates/dekopon-policy/src/lib.rs", "rust"),
    ("crates/x/tests/fixtures/prompt.md", "rust"),
    ("examples/catalog/skills/pull-request-review/SKILL.md", "rust"),
    ("examples/catalog/dekopon.yaml", "rust"),
    ("charts/dekopon/values.yaml", "rust chart"),
    ("charts/dekopon/values-pr-summarizer-linter.yaml", "rust chart"),
    ("charts/dekopon/ci/values-config-directory.yaml", "chart"),
    ("charts/dekopon/templates/configmap.yaml", "chart"),
    ("CHANGELOG.md", "chart"),
    (".github/scripts/verify_changelog.py", "rust chart"),
    ("Cargo.toml", "rust build otel"),
    ("Cargo.lock", "rust build"),
    ("crates/x/Cargo.toml", "rust build"),
    ("crates/x/build.rs", "rust build"),
    ("examples/providers/Cargo.lock", "rust build"),
    ("examples/providers/Cargo.toml", "rust build"),
    ("deny.toml", "rust build"),
    ("rust-toolchain.toml", "rust build"),
    (".cargo/wasmtime-optimization.toml", "rust build"),
    (".github/release-crates.txt", "rust build"),
    ("crates/x/wit/world.wit", "rust build"),
    ("crates/x/README.md", "build"),
    ("crates/dekopon-telemetry/README.md", "build"),
    ("crates/dekopon-telemetry/src/install.rs", "rust otel"),
    ("crates/x/src/trace_capture.rs", "rust otel"),
    ("crates/x/src/telemetry.rs", "rust otel"),
    ("examples/otel-traces/smoke-test.sh", "rust otel"),
    ("docs/design.md\0charts/dekopon/Chart.yaml", "chart"),
]


class ClassifyCiChangesTests(unittest.TestCase):
    def test_paths_answer_the_four_questions(self) -> None:
        for paths, expected in CASES:
            with self.subTest(paths=paths):
                output = subprocess.run(
                    [sys.executable, SCRIPT], input=f"{paths}\0", capture_output=True, text=True, check=True
                ).stdout
                answers = "".join(
                    f"run_{name}={str(name in expected.split()).lower()}\n" for name in EVERY.split()
                )
                self.assertEqual(output, answers)

    def test_main_covers_every_intervening_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=root, text=True).strip()

            git("init", "-q", "-b", "main")
            git("config", "user.name", "test")
            git("config", "user.email", "test@example.org")

            def commit(path):
                file = root / path
                file.parent.mkdir(parents=True, exist_ok=True)
                file.touch()
                git("add", path)
                git("commit", "-qm", path)
                return git("rev-parse", "HEAD")

            base = commit("LICENSE")
            git("switch", "-qc", "other")
            other = commit("other.md")
            git("switch", "-q", "main")
            chart = commit("charts/dekopon/Chart.yaml")
            code = commit("crates/x/src/lib.rs")
            docs = commit("README.md")
            gh = root / "gh"
            gh.write_text(
                '#!/bin/sh\n'
                '[ "$RUNS" != null ] || exit 42\n'
                '[ "$2" = "repos/example/repo/actions/workflows/ci.yml/runs?'
                'event=push&branch=main&status=completed&per_page=100" ] || exit 1\n'
                'echo "$RUNS" | jq -r "$4"\n'
            )
            gh.chmod(0o755)
            summary = root / "summary"

            def check(name, runs, covered, jobs):
                with self.subTest(history=name):
                    summary.write_text("")
                    data = None
                    if runs is not None:
                        data = {"workflow_runs": [{"head_sha": sha, "conclusion": result} for sha, result in runs]}
                    result = subprocess.run(
                        [sys.executable, "-B", SCRIPT.with_name("main_ci.py"), "ci.yml"],
                        cwd=root, capture_output=True, check=True, text=True,
                        env={
                            **os.environ,
                            "PATH": f"{root}:{os.environ['PATH']}",
                            "GITHUB_REPOSITORY": "example/repo",
                            "GITHUB_STEP_SUMMARY": str(summary),
                            "RUNS": json.dumps(data),
                        },
                    )
                    commits = [line[2:] for line in summary.read_text().splitlines() if line.startswith("- ")]
                    self.assertEqual(commits, covered)
                    self.assertEqual(result.stdout, "".join(
                        f"run_{key}={str(key in jobs.split()).lower()}\n" for key in EVERY.split()
                    ), result.stderr)
                    if runs is None:
                        self.assertIn("42", result.stderr)
                    print(name, [sha[:8] for sha in commits], jobs or "unconditional only")

            check("code then docs", [(chart, "success")], [code, docs], "rust")
            check("finished red", [(code, "failure"), (chart, "success")], [docs], "")
            check("cancelled", [(code, "cancelled"), (chart, "success")], [code, docs], "rust")
            check("forced gap", [(other, "success"), (code, "success")], [base, chart, code, docs], EVERY)
            check("no history", [], [base, chart, code, docs], EVERY)
            check("API unavailable", None, [base, chart, code, docs], EVERY)
            git("switch", "-q", "--detach", code)
            check("chart then code", [(base, "success")], [chart, code], "rust chart")
            git("revert", "--no-edit", code)
            check("reverted code", [(chart, "success")], [code, git("rev-parse", "HEAD")], "rust")


if __name__ == "__main__":
    unittest.main()
