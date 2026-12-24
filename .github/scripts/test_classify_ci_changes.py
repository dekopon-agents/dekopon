#!/usr/bin/env python3

import unittest

from classify_ci_changes import CATEGORIES, classify


class ClassifyCiChangesTests(unittest.TestCase):
    def assert_selected(self, paths: list[str], *selected: str) -> None:
        result = classify(paths)
        expected = {category: category in selected for category in CATEGORIES}
        self.assertEqual(result, expected)

    def test_catalog_fixture_family_selects_its_real_readers(self) -> None:
        self.assert_selected(["examples/catalog/dekopon.yaml"], "run_rust", "run_otel")
        for path in (
            "examples/catalog/skills/pull-request-review/SKILL.md",
            "examples/catalog/skills/pull-request-review/references/risk-checklist.md",
        ):
            with self.subTest(path=path):
                self.assert_selected([path], "run_rust", "run_otel", "run_docs")

    def test_prose_selects_only_the_documentation_lane(self) -> None:
        self.assert_selected(["docs/design.md", "README.md"], "run_docs")

    def test_agent_guide_selects_only_the_documentation_lane(self) -> None:
        self.assert_selected(["AGENTS.md"], "run_docs")

    def test_crate_readme_selects_documentation_and_package_lanes(self) -> None:
        self.assert_selected(
            ["crates/dekopon-brokerd/README.md"],
            "run_docs",
            "run_package",
        )

    def test_workspace_source_preserves_transitive_otel_coverage(self) -> None:
        self.assert_selected(
            ["crates/dekopon-policy/src/lib.rs"],
            "run_rust",
            "run_otel",
        )

    def test_lockfile_change_runs_every_rust_metadata_lane(self) -> None:
        self.assert_selected(
            ["Cargo.lock"],
            "run_rust",
            "run_otel",
            "run_package",
            "run_dependencies",
        )

    def test_optimized_wasmtime_inputs_select_rust_and_its_companion_lanes(self) -> None:
        for path in (".cargo/wasmtime-optimization.toml", ".github/scripts/optimized_lock.py"):
            with self.subTest(path=path):
                self.assert_selected(
                    [path],
                    "run_rust",
                    "run_otel",
                    "run_package",
                    "run_dependencies",
                )

    def test_optimized_lock_test_selects_the_job_that_runs_it(self) -> None:
        self.assert_selected([".github/scripts/test_optimized_lock.py"], "run_package")

    def test_crate_manifest_runs_package_and_dependency_checks(self) -> None:
        self.assert_selected(
            ["crates/dekopon-core/Cargo.toml"],
            "run_rust",
            "run_otel",
            "run_package",
            "run_dependencies",
        )

    def test_provider_workspace_files_run_rust_and_dependency_checks(self) -> None:
        for path in (
            "examples/providers/Cargo.lock",
            "examples/providers/Cargo.toml",
            "examples/providers/cli-probe/Cargo.toml",
        ):
            with self.subTest(path=path):
                self.assert_selected([path], "run_rust", "run_otel", "run_dependencies")

    def test_changelog_runs_release_chart_and_documentation_checks(self) -> None:
        self.assert_selected(
            ["CHANGELOG.md"],
            "run_release_metadata",
            "run_chart",
            "run_docs",
        )

    def test_release_prep_inputs_run_package_crates(self) -> None:
        package_lanes = ("run_rust", "run_package", "run_release_metadata")
        for path, expected_jobs in (
            (".github/workflows/ci.yml", {"package crates"}),
            (".github/scripts/release_prep.py", {"package crates"}),
            (".github/scripts/test_release_prep.py", {"package crates"}),
            (".github/scripts/verify_changelog.py", {"package crates"}),
            ("scripts/release-prep.sh", {"package crates"}),
            ("LICENSE-MIT", set()),
        ):
            with self.subTest(path=path):
                flags = classify([path])
                jobs = {"package crates"} if any(flags[lane] for lane in package_lanes) else set()
                self.assertEqual(jobs, expected_jobs)
                if not expected_jobs:
                    self.assertFalse(any(flags.values()))

    def test_chart_only_change_does_not_compile_rust(self) -> None:
        self.assert_selected(["charts/dekopon/templates/configmap.yaml"], "run_chart")

    def test_chart_values_the_example_tests_read_run_rust(self) -> None:
        for name in ("values.yaml", "values-pr-summarizer-linter.yaml"):
            with self.subTest(name=name):
                self.assert_selected(
                    [f"charts/dekopon/{name}"], "run_chart", "run_rust", "run_otel"
                )

    def test_chart_shell_change_selects_its_own_shellcheck_lane(self) -> None:
        self.assert_selected(["charts/dekopon/ci/verify-init-permissions.sh"], "run_chart")

    def test_dependency_policy_change_runs_only_dependency_check(self) -> None:
        self.assert_selected(["deny.toml"], "run_dependencies")

    def test_package_cache_helper_selects_package_validation(self) -> None:
        self.assert_selected([".github/scripts/prepare-package-cache.sh"], "run_package")

    def test_load_bearing_examples_and_provider_helper_run_rust(self) -> None:
        for path in (
            "examples/conditional-write/broker.yaml",
            "examples/mail-server/policies.cedar",
            "examples/providers/gateway-actions/broker.yaml",
            "examples/providers/gateway-actions/progress.cedar",
            "examples/slack/follow.cedar",
            "examples/slack/manifest.yaml",
            "examples/standalone-gateways/telegram.yaml",
            "examples/thread-reader/broker.yaml",
            "examples/vm-login/broker.yaml",
            "examples/native-readonly/catalog.yaml",
            "ci/toolchain.env",
            "examples/providers/build-component.sh",
            "examples/providers/gateway-control/build.sh",
            "examples/whatsapp/gatewayd.yaml",
        ):
            with self.subTest(path=path):
                self.assert_selected(
                    [path],
                    "run_rust",
                    "run_otel",
                )

    def test_crate_transcripts_run_rust(self) -> None:
        for name in (
            "codex-responses-tool-call.sse",
            "codex-responses-two-deltas.sse",
            "openai-chat-completions-tool-call.sse",
            "openai-chat-completions-two-deltas.sse",
        ):
            with self.subTest(name=name):
                self.assert_selected(
                    [f"crates/dekopon-test-support/transcripts/{name}"],
                    "run_rust",
                    "run_otel",
                )

    def test_otel_fixture_preserves_rust_and_smoke_coverage(self) -> None:
        self.assert_selected(
            ["examples/otel-traces/smoke-test.sh"],
            "run_rust",
            "run_otel",
        )

    def test_workspace_test_runner_selects_the_rust_lane(self) -> None:
        for path in (
            "scripts/profile-tests.py",
            "scripts/shard-tests.py",
            "scripts/shard-weights.json",
            "scripts/test_profile_tests.py",
            "scripts/test_shard_tests.py",
        ):
            with self.subTest(path=path):
                self.assert_selected([path], "run_rust", "run_otel")

    def test_ci_control_changes_fail_open_to_every_lane(self) -> None:
        self.assert_selected([".github/workflows/ci.yml"], *CATEGORIES)

    def test_gate_scripts_select_every_lane(self) -> None:
        for path in (
            ".github/scripts/test_daemon_dependency_gates.py",
            ".github/scripts/render-homebrew-formula.py",
            ".github/scripts/test_render_homebrew_formula.py",
        ):
            with self.subTest(path=path):
                self.assert_selected([path], *CATEGORIES)

    def test_categories_union_across_paths(self) -> None:
        self.assert_selected(
            ["crates/dekopon-policy/src/lib.rs", "charts/dekopon/values.yaml"],
            "run_rust",
            "run_otel",
            "run_chart",
        )


if __name__ == "__main__":
    unittest.main()
