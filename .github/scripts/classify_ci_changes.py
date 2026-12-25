#!/usr/bin/env python3
"""Answer which CI jobs a change needs: NUL-separated paths in, one `run_x=true|false` line each out.

ci.yml runs a job unless its answer is `false`, and an unknown path is Rust.
"""

import re
import sys

EVERYTHING = {".github/workflows/ci.yml", ".github/scripts/classify_ci_changes.py"}

# Rust tests read these although they look like docs or the chart.
READ_BY_RUST = re.compile(
    r"docs/authorization\.md|examples/catalog/.+|charts/dekopon/values[^/]*\.yaml|(crates|examples/providers)/[^/]+/(src|tests|examples)/.+"
)
NOT_RUST = re.compile(r"docs/.+|.+\.md|charts/dekopon/.+|LICENSE[^/]*")
BUILD = re.compile(
    r"(.+/)?(Cargo\.toml|Cargo\.lock|build\.rs|deny\.toml|rust-toolchain\.toml)|\.cargo/.+"
    r"|crates/[^/]+/(README\.md|wit/.+)|\.github/release-crates\.txt"
)
CHART = re.compile(r"charts/dekopon/.+|CHANGELOG\.md|\.github/scripts/(test_)?verify_changelog\.py")
DOCS = re.compile(r"docs/.+|.+\.md")
OTEL = re.compile(
    r"crates/dekopon-telemetry/.+|examples/otel-traces/.+|crates/(.+/)?[^/]*(telemetry|trace)[^/]*|Cargo\.toml"
)


def classify(path: str) -> dict[str, bool]:
    everything = path in EVERYTHING
    rust = bool(READ_BY_RUST.fullmatch(path) or not NOT_RUST.fullmatch(path))
    return {
        "run_rust": everything or rust,
        "run_build": everything or bool(BUILD.fullmatch(path)),
        "run_chart": everything or bool(CHART.fullmatch(path)),
        "run_docs": everything or bool(DOCS.fullmatch(path)),
        "run_otel": everything or (rust and bool(OTEL.fullmatch(path))),
    }


def main() -> None:
    paths = [path for path in sys.stdin.buffer.read().decode(errors="replace").split("\0") if path]
    answers = [classify(path) for path in paths]
    for question in classify(""):
        print(f"{question}={str(any(answer[question] for answer in answers)).lower()}")


if __name__ == "__main__":
    main()
