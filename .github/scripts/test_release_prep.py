import unittest

from release_prep import edit_chart, edit_workspace, parse_trailers, release_section


class ReleasePrepTests(unittest.TestCase):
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
