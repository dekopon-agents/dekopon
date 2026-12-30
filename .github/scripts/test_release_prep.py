import datetime
import json
import re
import tempfile
import unittest
from contextlib import chdir, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from release_notes import notes_request
from release_prep import (
    CHANGELOG,
    CHART,
    LOCK,
    MANIFEST,
    chart_entries,
    edit_chart,
    edit_workspace,
    fixture_builds,
    git,
    parse_trailers,
    prepare,
    prepare_cargo,
    prepare_changelog,
    rebuild_fixtures,
    release_from_main,
    release_section,
)


class ReleasePrepTests(unittest.TestCase):
    def test_repeated_trailers_land_once_in_first_seen_order(self):
        entries = parse_trailers(
            "a\n\nChangelog: Fixed: X\nChangelog: Fixed: X\n",
            "b\n\nChangelog: Added: X\nChangelog: Fixed: X\n",
        )
        self.assertEqual(entries["Fixed"], ["X"])
        self.assertEqual(entries["Added"], ["X"])

    def test_a_squash_of_three_revisions_keeps_only_its_last_block(self):
        message = (
            "feat: compare configurations (#3)\n\n"
            "* feat: compare configurations\n\n"
            "Changelog: Added: Compare two configs.\n\n"
            "* feat: compare configurations\n\n"
            "Changelog: Added: Compare two configurations side by side.\n"
            "Co-authored-by: Another contributor <another@example.invalid>\n\n"
            "* feat: compare configurations\n\n"
            "Body text quoting an old trailer:\n"
            "    Changelog: Added: Quoted text is not a trailer.\n\n"
            "Changelog: Added: Compare two configurations, field by field.\n"
            "Co-authored-by: Another contributor <another@example.invalid>\n"
        )
        entries = parse_trailers(message)
        self.assertEqual(entries, {**entries, "Added": ["Compare two configurations, field by field."]})
        self.assertFalse(any(entries[category] for category in entries if category != "Added"))

    def test_a_last_block_with_three_distinct_changes_keeps_all_three_in_order(self):
        message = (
            "fix: three changes (#4)\n\n"
            "* fix: first wording\n\n"
            "Changelog: Fixed: Handle IPv6: keep the address.\n\n"
            "* fix: final wording\n\n"
            "Changelog: Fixed: Keep IPv6 addresses intact.\n"
            "Co-authored-by: Another contributor <another@example.invalid>\n"
            "Changelog: Added: Compare two configurations.\n\n"
            "Changelog: Fixed: Keep retries bounded.\n"
        )
        entries = parse_trailers(message)
        self.assertEqual(entries["Added"], ["Compare two configurations."])
        self.assertEqual(entries["Fixed"], ["Keep IPv6 addresses intact.", "Keep retries bounded."])

    def test_a_squash_without_a_block_adds_nothing(self):
        for message in ("", "chore: tidy (#5)\n\n* chore: tidy\n\nNo user-visible change.\n"):
            with self.subTest(message=message):
                entries = parse_trailers(message)
                self.assertFalse(any(entries.values()))
        self.assertEqual(
            parse_trailers("feat: x\n\nChangelog: Added: X.\n", "chore: tidy\n")["Added"], ["X."],
        )

    def test_a_malformed_line_in_a_dropped_block_does_not_stop_the_release(self):
        message = "* a\n\nChangelog: Improve: Old.\n\n* b\n\nChangelog: Fixed: New.\n"
        self.assertEqual(parse_trailers(message)["Fixed"], ["New."])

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


class ReleaseFromMainTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(chdir(directory))
        git("init", "--quiet", "-b", "main")
        git("config", "user.name", "Release prep tests")
        git("config", "user.email", "release-prep@example.invalid")
        git("config", "core.hooksPath", "/dev/null")
        git("config", "commit.gpgsign", "false")
        CHART.parent.mkdir(parents=True)
        CHART.write_text('version: 0.88.0\nappVersion: "0.101.0"\n')
        CHANGELOG.write_text("## [Unreleased]\n\n## [0.101.0] - 2026-11-25\n\n- Older.\n")
        MANIFEST.write_text(
            '[workspace]\nmembers = ["crates/a"]\n[workspace.package]\nversion = "0.101.0"\n'
            '[workspace.dependencies]\na = { path = "crates/a", version = "=0.101.0" }\n'
        )
        LOCK.write_text("version = 4\n")
        git("add", ".")
        git("commit", "--quiet", "-m", "Previous release")
        git("tag", "--no-sign", "v0.101.0")
        CHART.write_text(CHART.read_text() + "description: A chart\n")
        git("commit", "--quiet", "-am", "Chart change", "-m", "Changelog: Fixed: Wrong.")
        self.source = git("rev-parse", "HEAD").strip()
        git("update-ref", "refs/remotes/origin/main", self.source)
        self.enterContext(patch("release_prep.prepare_cargo"))
        self.locks = self.enterContext(patch("release_prep.regenerate_locks"))
        self.output = self.enterContext(redirect_stdout(StringIO()))

    def preview(self, **options):
        return release_from_main("0.102.0", "0.89.0", self.source[:8], **options)

    def test_preview_is_repeatable_and_a_supplied_commit_must_match(self):
        refs = git("show-ref")
        MANIFEST.write_text("Local work")
        original = self.preview()
        self.assertEqual(self.preview(expect_commit=original), original)
        self.assertEqual(self.preview(), original)
        self.assertEqual(git("show-ref"), refs)
        self.assertEqual(MANIFEST.read_text(), "Local work")
        self.assertEqual(git("show", "-s", "--format=%P", original).strip(), self.source)
        self.assertIn("Changed files relative to", self.output.getvalue())
        self.assertIn('+appVersion: "0.102.0"', self.output.getvalue())
        self.assertIn('+version = "0.102.0"', self.output.getvalue())
        self.assertIn("- Wrong.", self.output.getvalue())
        with self.assertRaisesRegex(ValueError, "differs from preview"):
            self.preview(expect_commit=original, correction=("Wrong.", "Correct."))

    def test_now_returns_the_preview_commit(self):
        preview = self.preview()
        record = Path("record.json")
        self.assertEqual(self.preview(expect_commit="now", record=record), preview)
        self.assertEqual(json.loads(record.read_text())["commit"], preview)

    def test_only_now_skips_a_range_without_changelog_entries(self):
        git("tag", "--no-sign", "v0.101.1", self.source)
        self.source = self.commit_as("A person", "Update tests")
        git("update-ref", "refs/remotes/origin/main", self.source)
        record = Path("record.json")
        self.assertIsNone(self.preview(expect_commit="now", record=record))
        self.assertFalse(record.exists())
        for expected in ("", self.source):
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, "no Changelog trailers"):
                self.preview(expect_commit=expected)
        self.locks.assert_not_called()

    def test_next_cut_uses_the_main_parent_and_keeps_both_corrected_sections(self):
        commit = self.preview(correction=("Wrong.", "Correct."))
        self.assertEqual(self.output.getvalue().count("- Correct."), 2)
        self.assertNotIn("- Wrong.", self.output.getvalue())
        git("tag", "--no-sign", "-a", "v0.102.0", "-m", "v0.102.0", commit)
        git("commit", "--quiet", "--allow-empty", "-m", "Next", "-m", "Changelog: Added: Next.")
        head = git("rev-parse", "HEAD").strip()
        git("update-ref", "refs/remotes/origin/main", head)
        unrelated = git("commit-tree", "HEAD^{tree}", "-p", head, "-m", "Unrelated").strip()
        git("tag", "--no-sign", "v0.999.0", unrelated)
        with self.assertRaisesRegex(ValueError, r"matches the chart at v0\.102\.0"):
            prepare_changelog("0.103.0", "0.89.0", head)
        next_commit = release_from_main("0.103.0", "0.90.0", head)
        text = git("show", f"{next_commit}:{CHANGELOG}")
        self.assertEqual(text.count("- Correct."), 2)
        self.assertNotIn("- Wrong.", text)
        self.assertEqual(text.count("- Next."), 1)
        self.assertTrue(text.endswith(git("show", f"{commit}:{CHANGELOG}").split("\n\n", 1)[1]))

    def test_release_notes_keep_the_same_core_range_after_a_later_cut(self):
        git("tag", "--no-sign", "-a", "v0.102.0", "-m", "First", self.preview())
        expected = {"tag_name": "v0.103.0", "previous_tag_name": "v0.102.0"}
        for version, chart in (("0.103.0", "0.90.0"), ("0.104.0", "0.91.0")):
            git("commit", "--quiet", "--allow-empty", "-m", f"Changelog: Added: Change for {version}.")
            source = git("rev-parse", "HEAD").strip()
            git("update-ref", "refs/remotes/origin/main", source)
            commit = release_from_main(version, chart, source)
            git("tag", "--no-sign", "-a", f"v{version}", "-m", version, commit)
            git("tag", "--no-sign", f"dekopon-chart-{chart}", commit)
            self.assertEqual(notes_request("v0.103.0"), expected)

    def test_record_holds_the_commit_the_log_prints(self):
        record = Path("record.json")
        commit = self.preview(record=record)
        printed = re.search(r"(?m)^Release commit for v0\.102\.0 and dekopon-chart-0\.89\.0: (\w+)$",
                            self.output.getvalue())
        self.assertEqual(printed[1], commit)
        preview = json.loads(record.read_text())
        self.assertEqual(preview, {
            "version": "0.102.0", "chart_version": "0.89.0", "source": self.source, "commit": commit,
            "changelog": preview["changelog"],
        })
        record.unlink()
        self.assertEqual(self.preview(expect_commit=commit, record=record), commit)
        self.assertEqual(json.loads(record.read_text()), preview)

    def test_two_squashes_keep_log_order_and_the_record_holds_the_written_changelog(self):
        git("commit", "--quiet", "--allow-empty", "-m", "feat: first (#1)", "-m",
            "* feat: first\n\nChangelog: Added: First, early wording.\n\n"
            "* feat: first\n\nChangelog: Added: First.\nChangelog: Fixed: First fix.")
        git("commit", "--quiet", "--allow-empty", "-m", "chore: no change (#2)")
        git("commit", "--quiet", "--allow-empty", "-m", "feat: second (#3)", "-m",
            "* feat: second\n\nChangelog: Added: Second, early wording.\n\n"
            "* feat: second\n\nChangelog: Added: Second.")
        self.source = git("rev-parse", "HEAD").strip()
        git("update-ref", "refs/remotes/origin/main", self.source)
        record = Path("record.json")
        commit = self.preview(record=record)
        timestamp = int(git("show", "-s", "--format=%ct", self.source))
        date = datetime.datetime.fromtimestamp(timestamp, datetime.timezone.utc).date().isoformat()
        expected = (
            f"## [0.102.0] - {date}\n\n### Added\n\n- Second.\n- First.\n\n"
            "### Fixed\n\n- First fix.\n- Wrong.\n\n"
            f"## [dekopon-chart-0.89.0] - {date}\n\n### Changed\n\n"
            "- Chart 0.89.0 targets core v0.102.0 and renders the `v0.102.0` image tag.\n\n"
            "### Fixed\n\n- Wrong.\n\n"
        )
        self.assertEqual(json.loads(record.read_text())["changelog"], expected)
        self.assertEqual(
            git("show", f"{commit}:{CHANGELOG}"),
            CHANGELOG.read_text().replace("## [0.101.0]", expected + "## [0.101.0]"),
        )
        published = Path("published.json")
        self.assertEqual(self.preview(expect_commit=commit, record=published), commit)
        self.assertEqual(published.read_text(), record.read_text())

    def commit_as(self, author, *paragraphs):
        body = [part for paragraph in paragraphs for part in ("-m", paragraph)]
        git("commit", "--quiet", "--allow-empty", f"--author={author} <{author}@example.invalid>", *body)
        return git("rev-parse", "HEAD").strip()

    def test_a_release_of_only_dependabot_commits_gets_one_line_with_their_versions(self):
        git("tag", "--no-sign", "v0.102.0", self.source)
        updates = []
        for paragraphs, expected in (
            (
                ("build(deps): bump example/base from `46bae19` to `1472269` (#5)",
                 "Bumps example/base from `46bae19` to `1472269`."),
                ["`example/base` from `46bae19` to `1472269`"],
            ),
            (
                ("build(deps): bump the actions group with 2 updates (#6)",
                 "Updates `example/install` from 2.90.19 to 2.91.3\n- [Commits](https://example.invalid)",
                 "Updates `example/release` from 3.0.5 to 3.0.6\n- [Commits](https://example.invalid)"),
                ["`example/install` from 2.90.19 to 2.91.3", "`example/release` from 3.0.5 to 3.0.6"],
            ),
            (
                ("build(deps): bump example/cache", "Updates `example/cache` from 2.9.2 to 2.9.3"),
                ["`example/cache` from 2.9.2 to 2.9.3"],
            ),
        ):
            with self.subTest(title=paragraphs[0]):
                head = self.commit_as("dependabot[bot]", *paragraphs)
                updates += expected
                _, section = prepare_changelog("0.103.0", "0.90.0", head)
                core, _ = section.split("## [dekopon-chart-0.90.0]")
                self.assertEqual(
                    core.split("\n\n", 1)[1], f"### Changed\n\n- Dependency updates: {', '.join(updates)}.\n\n",
                )

    def test_dependabot_commits_add_no_line_beside_any_other_commit(self):
        title = "build(deps): bump example/base from 1.0.0 to 1.0.1"
        _, section = prepare_changelog("0.102.0", "0.89.0", self.commit_as("dependabot[bot]", title))
        self.assertIn("- Wrong.", section)
        self.assertNotIn("Dependency updates", section)
        git("tag", "--no-sign", "v0.102.0", self.source)
        with self.assertRaisesRegex(ValueError, "no Changelog trailers"):
            prepare_changelog("0.103.0", "0.90.0", self.commit_as("A person", title))

    def test_a_range_with_no_commits_is_refused(self):
        git("tag", "--no-sign", "v0.102.0", self.source)
        with self.assertRaisesRegex(ValueError, "no Changelog trailers"):
            prepare_changelog("0.103.0", "0.90.0", self.source)

    def test_a_dependabot_commit_without_versions_is_refused_by_its_title(self):
        git("tag", "--no-sign", "v0.102.0", self.source)
        head = self.commit_as("dependabot[bot]", "build(deps): bump example/base")
        with self.assertRaisesRegex(ValueError, "no package versions .* bump example/base"):
            prepare_changelog("0.103.0", "0.90.0", head)

    def test_a_refusal_writes_no_record(self):
        commit = self.preview()
        record = Path("record.json")
        with self.assertRaisesRegex(ValueError, "differs from preview"):
            self.preview(expect_commit=commit[::-1], record=record)
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.preview(correction=("Missing.", "Correct."), record=record)
        git("tag", "--no-sign", "v0.102.0", commit)
        with self.assertRaisesRegex(ValueError, "already tagged"):
            self.preview(expect_commit=commit, record=record)
        self.assertFalse(record.exists())

    def test_either_existing_tag_stops_publication_but_allows_replay(self):
        commit = self.preview()
        for tag in ("dekopon-chart-0.89.0", "v0.102.0"):
            with self.subTest(tag=tag):
                git("tag", "--no-sign", tag, commit)
                self.assertEqual(self.preview(), commit)
                with self.assertRaisesRegex(ValueError, f"already tagged: .*{tag}"):
                    self.preview(expect_commit=commit)

    def test_unmatched_or_multiline_corrections_fail_before_building(self):
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.preview(correction=("Missing.", "Correct."))
        with self.assertRaisesRegex(ValueError, "single nonempty"):
            self.preview(correction=("Wrong.", "Two\nlines."))
        self.locks.assert_not_called()

    def test_an_unmerged_source_fails_before_building(self):
        git("commit", "--quiet", "--allow-empty", "-m", "Off main")
        self.source = git("rev-parse", "HEAD").strip()
        with self.assertRaisesRegex(ValueError, "first-parent history"):
            self.preview()
        self.locks.assert_not_called()

    def test_interrupt_leaves_no_worktree_or_refs(self):
        before = git("worktree", "list", "--porcelain")
        refs = git("show-ref")
        self.locks.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            self.preview()
        self.assertEqual(git("worktree", "list", "--porcelain"), before)
        self.assertEqual(git("show-ref"), refs)
        self.assertEqual(git("status", "--porcelain"), "")
        self.locks.side_effect = None
        self.preview()

    def test_a_component_git_does_not_hold_is_built_without_joining_the_release_commit(self):
        providers = Path("examples/providers").resolve()
        for name in ("held", "ignored"):
            source = providers / name
            source.mkdir(parents=True)
            (source / "Cargo.lock").write_text('[[package]]\nname = "a"\nversion = "0.101.0"\n')
            script = source / "build.sh"
            script.write_text(f'#!/bin/sh\necho built > "$(dirname "$0")/../{name}-provider.wasm"\n')
            script.chmod(0o755)
        (providers / "held-provider.wasm").write_text("old\n")
        Path(".gitignore").write_text("/examples/providers/ignored-provider.wasm\n")
        git("add", ".")
        git("commit", "--quiet", "-m", "Add providers")
        self.assertEqual(
            {script.parent.name: component for script, _, component, _ in fixture_builds(MANIFEST.read_text())},
            {"held": Path("examples/providers/held-provider.wasm"), "ignored": None},
        )
        with patch("release_prep.prepare_cargo", return_value=["true"]):
            prepare("0.102.0", "0.89.0")
        self.assertEqual((providers / "ignored-provider.wasm").read_text(), "built\n")
        changed = git("status", "--porcelain", "--", "examples").split()
        self.assertEqual(changed, ["M", "examples/providers/held-provider.wasm"])

    def test_providers_that_share_a_lock_fetch_and_update_it_once(self):
        lock_text = '[[package]]\nname = "a"\nversion = "0.101.0"\n'
        shared = Path("examples/providers/Cargo.lock")
        own = Path("crates/a/tests/fixture/own/Cargo.lock")
        for script in (Path("examples/providers/one/build.sh"), Path("examples/providers/two/build.sh"),
                       own.with_name("build.sh")):
            script.parent.mkdir(parents=True)
            script.write_text("#!/bin/sh\n")
        for lock in (shared, own):
            lock.write_text(lock_text)
        git("add", ".")
        fixtures = list(fixture_builds(MANIFEST.read_text()))
        self.assertEqual(
            {(script.parent.name, lock) for script, lock, _, depends in fixtures if depends},
            {("one", shared), ("two", shared), ("own", own)},
        )
        with patch("release_prep.subprocess.run") as run:
            rebuild_fixtures(["cargo"], fixtures, {})
        commands = [call.args[0] for call in run.call_args_list]
        updates = [command[-1] for command in commands if command[0] == "cargo"]
        self.assertCountEqual(updates, [str(lock.with_name("Cargo.toml")) for lock in (shared, own)])
        self.assertEqual([command[0] for command in commands[:2]], ["cargo", "cargo"])
        self.assertEqual(len(commands), 5)

        Path("rust-toolchain.toml").write_text('[toolchain]\nchannel = "1.0.0"\n')
        with (
            patch("release_prep.subprocess.run") as run,
            patch("release_prep.subprocess.check_output", return_value="wasm32-unknown-unknown\n"),
        ):
            prepare_cargo(fixtures, True)
        fetched = [call.args[0][-1] for call in run.call_args_list if "fetch" in call.args[0]]
        self.assertCountEqual(fetched, [MANIFEST, shared.with_name("Cargo.toml"), own.with_name("Cargo.toml")])

    def test_legacy_prep_still_edits_in_place_and_requires_a_new_chart_version(self):
        refs = git("show-ref")
        with self.assertRaisesRegex(ValueError, r"chart version 0\.88\.0 matches the chart at v0\.101\.0"):
            prepare("0.102.0", "0.88.0")
        prepare("0.102.0", "0.89.0")
        self.assertIn("## [0.102.0]", CHANGELOG.read_text())
        self.assertIn('appVersion: "0.102.0"', CHART.read_text())
        self.assertEqual(git("show-ref"), refs)


if __name__ == "__main__":
    unittest.main()
