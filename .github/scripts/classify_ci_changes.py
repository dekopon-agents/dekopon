#!/usr/bin/env python3
"""Classify changed paths into the smallest safe CI lanes.

The workflow treats a missing output as "run", so this script may optimize only
successful classifications. Keep every category conservative: an unnecessary
job is cheaper than silently losing coverage.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

TIP_CATEGORIES = (
    "run_rust",
    "run_otel",
    "run_package",
    "run_dependencies",
    "run_release_metadata",
    "run_chart",
    "run_docs",
)
CATEGORIES = (*TIP_CATEGORIES, "run_macos_descriptors")

CI_CONTROL_INPUTS = {
    ".github/workflows/ci.yml",
    ".github/scripts/classify_ci_changes.py",
}

BROAD_CI_INPUTS = CI_CONTROL_INPUTS | {
    ".github/dependabot.yml",
    ".github/workflows/cache-warm.yml",
    ".github/workflows/container-image.yml",
    ".github/workflows/release.yml",
    ".github/workflows/wasmtime-optimization.yml",
    ".github/scripts/test_stage_image_context.py",
    "ci/stage-image-context.sh",
    ".github/scripts/test_classify_ci_changes.py",
    ".github/scripts/test_daemon_dependency_gates.py",
    ".github/scripts/render-homebrew-formula.py",
    ".github/scripts/test_render_homebrew_formula.py",
}

RUST_ROOT_INPUTS = {
    ".clippy.toml",
    ".rustfmt.toml",
    "Cargo.lock",
    "Cargo.toml",
    "clippy.toml",
    "rust-toolchain.toml",
    "rustfmt.toml",
    "ci/fetch-external-provider-components.sh",
    "scripts/profile-tests.py",
    "scripts/shard-tests.py",
    "scripts/shard-weights.json",
    "scripts/test_profile_tests.py",
    "scripts/test_shard_tests.py",
    "wit/clock/clock.wit",
    "wit/http/http.wit",
    "wit/storage/storage.wit",
}

COPIED_CONFIG_INPUTS = {
    "charts/dekopon/values-pr-summarizer-linter.yaml",
    "charts/dekopon/values.yaml",
    "examples/providers/gateway-actions/broker.yaml",
    "examples/providers/gateway-actions/progress.cedar",
    "examples/slack/follow.cedar",
}

PACKAGE_ROOT_INPUTS = {
    ".github/release-crates.txt",
    ".github/scripts/prepare-package-cache.sh",
    ".github/scripts/test_verify_release_metadata.py",
    ".github/scripts/verify-release-metadata.py",
    "Cargo.lock",
    "Cargo.toml",
    "rust-toolchain.toml",
}

RELEASE_METADATA_INPUTS = {
    ".github/release-crates.txt",
    ".github/scripts/release_prep.py",
    ".github/scripts/test_release_prep.py",
    ".github/scripts/test_verify_changelog.py",
    ".github/scripts/test_verify_release_metadata.py",
    ".github/scripts/verify-release-metadata.py",
    ".github/scripts/verify_changelog.py",
    "CHANGELOG.md",
    "Cargo.toml",
    "scripts/release-prep.sh",
}

CRATE_INPUT = re.compile(
    r"^crates/([^/]+)/(Cargo\.toml|build\.rs|(?:src|tests|examples|benches|wit|transcripts)/.+|"
    r"(?:\.clippy|clippy|\.rustfmt|rustfmt)\.toml)$"
)
PROVIDER_INPUT = re.compile(
    r"^examples/providers/[^/]+/(Cargo\.lock|Cargo\.toml|build\.rs|"
    r"(?:src|tests|examples|benches|wit)/.+|"
    r"(?:\.clippy|clippy|\.rustfmt|rustfmt)\.toml)$"
)
PACKAGE_INPUT = re.compile(r"^crates/[^/]+/(Cargo\.toml|build\.rs|README\.md|wit/.+)$")


def _classify_tip_path(path: str) -> dict[str, bool]:
    flags = dict.fromkeys(TIP_CATEGORIES, path in BROAD_CI_INPUTS)

    if path.startswith(".cargo/"):
        flags.update(
            run_rust=True,
            run_package=True,
            run_dependencies=True,
        )

    if path in RUST_ROOT_INPUTS or path.startswith("examples/catalog/"):
        flags["run_rust"] = True

    crate = CRATE_INPUT.fullmatch(path)
    if crate:
        flags["run_rust"] = True

    if PROVIDER_INPUT.fullmatch(path):
        flags["run_rust"] = True

    if (
        path.startswith("examples/conditional-write/")
        or re.fullmatch(r"examples/slack/[^/]+\.yaml", path)
        or path.startswith("examples/standalone-gateways/")
        or path.startswith("examples/thread-reader/")
        or path.startswith("examples/vm-login/")
        or path.startswith("examples/whatsapp/")
        or path == "examples/native-readonly/catalog.yaml"
        or path == "examples/providers/build-component.sh"
        or path in COPIED_CONFIG_INPUTS
    ):
        flags["run_rust"] = True

    if re.fullmatch(r"examples/providers/[^/]+-provider\.wasm", path):
        flags["run_rust"] = True

    if path.startswith("examples/otel-traces/"):
        flags.update(run_rust=True, run_otel=True)

    if path in PACKAGE_ROOT_INPUTS or PACKAGE_INPUT.fullmatch(path):
        flags["run_package"] = True

    if path in {"Cargo.lock", "Cargo.toml", "deny.toml", "rust-toolchain.toml"} or path.startswith(
        ".cargo/"
    ):
        flags["run_dependencies"] = True

    if crate and crate.group(2) in {"Cargo.toml", "build.rs"}:
        flags["run_dependencies"] = True
    if PROVIDER_INPUT.fullmatch(path) and path.endswith(("Cargo.lock", "Cargo.toml", "build.rs")):
        flags["run_dependencies"] = True

    if path in RELEASE_METADATA_INPUTS:
        flags["run_release_metadata"] = True

    if (
        path == "CHANGELOG.md"
        or path.startswith("charts/dekopon/")
        or path in {
            ".github/scripts/test_verify_changelog.py",
            ".github/scripts/verify_changelog.py",
        }
    ):
        flags["run_chart"] = True

    if path.startswith("docs/") or path.casefold().endswith(".md"):
        flags["run_docs"] = True

    # Preserve OTLP smoke coverage for every Rust-affecting change. It exercises
    # normal dependencies outside the binary crates, so path-only direct-crate
    # gating would silently lose coverage.
    if flags["run_rust"]:
        flags["run_otel"] = True

    return flags


def classify(
    paths: list[str], *, macos_paths: list[str] | None = None, verbose: bool = False
) -> dict[str, bool]:
    inputs = {path: _classify_tip_path(path) for path in paths}
    if macos_paths is None:
        macos_paths = paths
    for path in macos_paths:
        if (
            path.startswith("crates/dekopon-broker-protocol/")
            or path == "rust-toolchain.toml"
            or path in CI_CONTROL_INPUTS
        ):
            inputs.setdefault(path, {})["run_macos_descriptors"] = True

    result = dict.fromkeys(CATEGORIES, False)
    for path, flags in inputs.items():
        selected = [name for name, enabled in flags.items() if enabled]
        for category in selected:
            result[category] = True
        if verbose and selected:
            print(f"CI input: {path} -> {', '.join(selected)}")
    return result


def _write_outputs(destination: Path, result: dict[str, bool]) -> None:
    with destination.open("a", encoding="utf-8") as output:
        for category in CATEGORIES:
            output.write(f"{category}={str(result[category]).lower()}\n")
        output.write(f"run_expensive={str(any(result.values())).lower()}\n")


def _write_summary(destination: Path, path_count: int, result: dict[str, bool]) -> None:
    with destination.open("a", encoding="utf-8") as summary:
        summary.write("### CI path classification\n\n")
        summary.write("| Lane | Selected |\n|---|---:|\n")
        for category in CATEGORIES:
            summary.write(f"| `{category}` | `{str(result[category]).lower()}` |\n")
        summary.write(f"\nChanged paths considered: {path_count}.\n")


def _paths(raw_paths: bytes) -> list[str]:
    return [raw.decode("utf-8") for raw in raw_paths.split(b"\0") if raw]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--github-output", type=Path, required=True)
    parser.add_argument("--summary", type=Path)
    parser.add_argument("--macos-paths", type=Path)
    args = parser.parse_args()

    paths = _paths(sys.stdin.buffer.read())
    macos_paths = _paths(args.macos_paths.read_bytes()) if args.macos_paths else None
    result = classify(paths, macos_paths=macos_paths, verbose=True)

    _write_outputs(args.github_output, result)
    if args.summary:
        _write_summary(args.summary, len(set(paths).union(macos_paths or [])), result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
