#!/usr/bin/env python3

import subprocess
import sys
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("classify_ci_changes.py")
EVERY = "rust build chart docs otel"

CASES = [
    # changed paths, the questions answered yes
    ("some/new-file", "rust"),
    ("Dockerfile", "rust"),
    (".github/scripts/semver_floor.py", "rust"),
    ("ci/model_fixture.py", "rust"),
    ("ci/slack-questions-requirements.txt", "rust"),
    ("ci/slack_socket_fixture.py", "rust"),
    ("ci/test_slack_questions.py", "rust"),
    (".github/workflows/ci.yml", EVERY),
    (".github/scripts/classify_ci_changes.py", EVERY),
    ("README.md", "docs"),
    ("docs/design.md", "docs"),
    ("docs/authorization.md", "rust docs"),
    ("docs/diagram.svg", "docs"),
    ("LICENSE-MIT", ""),
    ("crates/dekopon-policy/src/lib.rs", "rust"),
    ("crates/x/tests/fixtures/prompt.md", "rust docs"),
    ("examples/catalog/skills/pull-request-review/SKILL.md", "rust docs"),
    ("examples/catalog/dekopon.yaml", "rust"),
    ("charts/dekopon/values.yaml", "rust chart"),
    ("charts/dekopon/values-pr-summarizer-linter.yaml", "rust chart"),
    ("charts/dekopon/ci/values-config-directory.yaml", "chart"),
    ("charts/dekopon/templates/configmap.yaml", "chart"),
    ("CHANGELOG.md", "chart docs"),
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
    ("crates/x/README.md", "build docs"),
    ("crates/dekopon-telemetry/README.md", "build docs"),
    ("crates/dekopon-telemetry/src/install.rs", "rust otel"),
    ("crates/x/src/trace_capture.rs", "rust otel"),
    ("crates/x/src/telemetry.rs", "rust otel"),
    ("examples/otel-traces/smoke-test.sh", "rust otel"),
    ("docs/design.md\0charts/dekopon/Chart.yaml", "chart docs"),
]


class ClassifyCiChangesTests(unittest.TestCase):
    def test_paths_answer_the_five_questions(self) -> None:
        for paths, expected in CASES:
            with self.subTest(paths=paths):
                output = subprocess.run(
                    [sys.executable, SCRIPT], input=f"{paths}\0", capture_output=True, text=True, check=True
                ).stdout
                answers = "".join(
                    f"run_{name}={str(name in expected.split()).lower()}\n" for name in EVERY.split()
                )
                self.assertEqual(output, answers)


if __name__ == "__main__":
    unittest.main()
