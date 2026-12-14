import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from unittest.mock import patch

from release_prep import (
    CHART,
    chart_entries,
    edit_chart,
    edit_workspace,
    git,
    parse_trailers,
    prepare_changelog,
    release_section,
)


class ReleasePrepTests(unittest.TestCase):
    def test_repeated_trailers_land_once_in_first_seen_order(self):
        messages = (
            "a\n\nChangelog: Fixed: X\nChangelog: Fixed: X\n\nb\n\n"
            "Changelog: Added: X\nChangelog: Fixed: X\n"
        )
        entries = parse_trailers(messages)
        self.assertEqual(entries["Fixed"], ["X"])
        self.assertEqual(entries["Added"], ["X"])

    def test_squashed_commit_bodies_keep_all_changelog_entries_in_order(self):
        messages = (
            "A squashed change\n\n"
            "* First change\n\n"
            "Changelog: Fixed: Handle IPv6: keep the address.\n"
            "Co-authored-by: Another contributor\n\n"
            "* Second change\n\n"
            "Changelog: Added: Compare two configurations.\n"
            "Changelog: Fixed: Keep retries bounded.\n"
            "    Changelog: Changed: Quoted text is not a trailer.\n"
        )
        entries = parse_trailers(messages)
        self.assertEqual(entries["Added"], ["Compare two configurations."])
        self.assertEqual(entries["Changed"], [])
        self.assertEqual(entries["Fixed"], ["Handle IPv6: keep the address.", "Keep retries bounded."])

    def test_malformed_changelog_trailer_is_reported(self):
        for line in ("Changelog: Improve: Detail.", "Changelog: Fixed: ", "Changelog: Added"):
            with self.subTest(line=line), self.assertRaisesRegex(ValueError, "expected Changelog"):
                parse_trailers(line)

    def test_wrapped_changelog_trailer_is_reported(self):
        messages = "Changelog: Fixed: Keep retries bounded when the broker\nrestarts mid-request.\n"
        with self.assertRaisesRegex(ValueError, r"expected Changelog.*'restarts mid-request\.'"):
            parse_trailers(messages)
        with self.assertRaisesRegex(ValueError, r"expected Changelog.*'https://example\.invalid/x'"):
            parse_trailers("Changelog: Fixed: See\nhttps://example.invalid/x\n")

    def test_lines_after_a_trailer_that_are_not_wrapped_prose_still_parse(self):
        for following in (
            "    Changelog: Changed: Quoted text is not a trailer.",
            "Co-authored-by: Another contributor <another@example.invalid>",
            "Co-authored-by:\tAnother contributor <another@example.invalid>",
            "Co-authored-by : Another contributor <another@example.invalid>",
            "Signed-off-by:Another contributor <another@example.invalid>",
            "",
            "* Next squashed change",
        ):
            with self.subTest(following=following):
                entries = parse_trailers(f"Changelog: Fixed: Keep retries bounded.\n{following}\n")
                self.assertEqual(entries["Fixed"], ["Keep retries bounded."])
                self.assertEqual(entries["Changed"], [])

    def test_workspace_bump_only_moves_its_version_and_exact_internal_pins(self):
        manifest = '''[workspace]
members = ["crates/a", "crates/b"]

[workspace.package]
version = "0.100.0" # Release number
rust-version = "0.100.0"

[workspace.dependencies]
a = { path = "crates/a", version = "=0.100.0", default-features = false }
b = { version = "*", path = "crates/b" }
external = { version = "=0.100.0" }

[package]
version = "0.100.0"
'''
        expected = manifest.replace('version = "0.100.0" #', 'version = "0.101.0" #')
        expected = expected.replace('path = "crates/a", version = "=0.100.0"',
                                    'path = "crates/a", version = "=0.101.0"')
        self.assertEqual(edit_workspace(manifest, "0.101.0"), expected)
        self.assertEqual(edit_workspace(expected, "0.101.0"), expected)

    def test_chart_bump_preserves_unrelated_values_and_quoting(self):
        metadata = 'version: 0.87.0 # Chart\nappVersion: "0.100.0"\nannotations:\n  version: 0.87.0\n'
        expected = 'version: 0.88.0 # Chart\nappVersion: "0.101.0"\nannotations:\n  version: 0.87.0\n'
        self.assertEqual(edit_chart(metadata, "0.101.0", "0.88.0"), expected)
        self.assertEqual(edit_chart(expected, "0.101.0", "0.88.0"), expected)

    def test_chart_notes_include_trailers_from_chart_changes(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            git("init", "--quiet")
            git("config", "user.name", "Release prep tests")
            git("config", "user.email", "release-prep@example.invalid")
            git("config", "core.hooksPath", "/dev/null")
            git("commit", "--quiet", "--no-gpg-sign", "--allow-empty", "-m", "Cut base")
            base = git("rev-parse", "HEAD").strip()

            CHART.parent.mkdir(parents=True)
            CHART.write_text("version: 0.88.0\n", encoding="utf-8")
            git("add", str(CHART))
            git("commit", "--quiet", "--no-gpg-sign", "-m", "Change chart",
                "-m", "Changelog: Changed: Reload chart configuration.")
            Path("Cargo.toml").write_text("[workspace]\n", encoding="utf-8")
            git("add", "Cargo.toml")
            git("commit", "--quiet", "--no-gpg-sign", "-m", "Change core",
                "-m", "Changelog: Changed: Keep core processing bounded.")

            entries = chart_entries(f"{base}..HEAD", "0.102.0", "0.89.0")

        self.assertEqual(entries["Changed"], [
            "Chart 0.89.0 targets core v0.102.0 and renders the `v0.102.0` image tag.",
            "Reload chart configuration.",
        ])

    def test_a_message_without_a_final_newline_does_not_run_into_the_next_commit(self):
        with tempfile.TemporaryDirectory() as directory, chdir(directory):
            git("init", "--quiet")
            git("config", "user.name", "Release prep tests")
            git("config", "user.email", "release-prep@example.invalid")
            CHART.parent.mkdir(parents=True)
            head = None
            for number in range(3):
                CHART.write_text(f"version: 0.88.{number}\n", encoding="utf-8")
                git("add", str(CHART))
                message = Path(directory, "message")
                message.write_text(f"feat(chart): change {number}\n\nChangelog: Changed: Entry {number}.", encoding="utf-8")
                parent = ["-p", head] if head else []
                head = git("commit-tree", git("write-tree").strip(), *parent, "-F", str(message)).strip()

            entries = chart_entries(head, "0.102.0", "0.89.0")

        self.assertEqual(entries["Changed"][1:], ["Entry 2.", "Entry 1.", "Entry 0."])

    def test_chart_version_must_differ_from_the_previous_release(self):
        responses = {
            "describe": "v0.101.0\n",
            "rev-parse": "previous-sha\n",
            "show": "version: 0.88.0\n",
            "log": "Changelog: Changed: Reload chart configuration.\n",
            "for-each-ref": "2026-11-28T19:26:01Z\n",
        }

        with (
            tempfile.TemporaryDirectory() as directory,
            chdir(directory),
            patch("release_prep.git", side_effect=lambda command, *args: responses[command]),
        ):
            Path("CHANGELOG.md").write_text("## [Unreleased]\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, r"chart version 0\.88\.0 matches the chart at v0\.101\.0"):
                prepare_changelog("0.102.0", "0.88.0", "cut-sha")

    def test_existing_release_wording_survives_while_expected_wording_is_reported(self):
        base = "# Changelog\n\n## [Unreleased]\n\n## [0.100.0] - 2026-11-25\n\n- Older.\n"
        entries = parse_trailers("Changelog: Fixed: Fix a bug.\nChangelog: Added: Add an option.\n")
        expected = "## [0.101.0] - 2026-11-27\n\n### Added\n\n- Add an option.\n\n### Fixed\n\n- Fix a bug.\n\n"
        updated, section = release_section(base, "## [Unreleased]", "0.101.0", "2026-11-27", entries)
        self.assertEqual(section, expected)
        self.assertEqual(updated, base.replace("## [0.100.0]", expected + "## [0.100.0]"))
        edited = updated.replace("Fix a bug.", "Fix intermittent timeouts.")
        self.assertEqual(
            release_section(edited, "## [Unreleased]", "0.101.0", "2026-11-28", entries),
            (edited, expected),
        )


if __name__ == "__main__":
    unittest.main()
