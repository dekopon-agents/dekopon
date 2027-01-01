from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import ci_timing as timing
from test_profile_tests import profile


FULL = {f"run_{key}": "true" for key in ("rust", "chart", "build", "otel")}
MARKDOWN = dict.fromkeys(FULL, "false")


def stamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def jobs(run, durations, flags=FULL, dispatch=4):
    return [dict(name=timing.NAMES[key], run_id=run["id"], run_attempt=run["run_attempt"],
                 head_sha=run["head_sha"], conclusion="success", created_at=stamp(0), started_at=stamp(dispatch),
                 completed_at=stamp(dispatch + durations.get(key, 1)),
                 labels=["ubuntu-24.04-arm" if key in (*timing.ARM, "arm") else "ubuntu-24.04"])
            for key in timing.graph(run["event"], flags)]


def write_jobs(directory, attempt, records):
    (directory / f"jobs-{attempt}.json").write_text(json.dumps(dict(jobs=records, total_count=len(records))))


class ReplayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.summary = self.root / "summary"
        self.folder = self.root / "timings"
        self.folder.mkdir()
        self.run_data = dict(id=14, event="pull_request", run_attempt=1, head_sha="proposal",
                             created_at=stamp(0), run_started_at=stamp(0))
        env = patch.dict(os.environ, GITHUB_RUN_ID="14", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA="tested",
                         SOURCE_HEAD="proposal", SOURCE_BASE="parent", GITHUB_EVENT_NAME="pull_request",
                         GITHUB_STEP_SUMMARY=str(self.summary), RUNNER_TEMP=str(self.root), FLAGS=json.dumps(FULL))
        env.start()
        self.addCleanup(env.stop)
        digest = patch.object(profile, "sha256", return_value="locked")
        digest.start()
        self.addCleanup(digest.stop)
        self.groups = {}
        for key in (*timing.GROUPS, "docs", *timing.SHARDS, *timing.AUX):
            self.record(key, {"steady": .25})
        self.durations = {"changes": 7, "builder": 244, "shard-2": 157, "test": 20, "quality": 6}

    def record(self, key, values, **targets):
        arm = timing.AUX.get(key) in (*timing.ARM, "arm")
        venue = dict(os="Linux", arch="aarch64" if arm else "x86_64", rustc="pinned", cpus=4, threads=None)
        ident = dict(revision="tested", run_attempt="1", run_id="14")
        self.groups[key] = profile.measurement(ident, venue, {key: values, **targets}, profile.SELECTION)

    def history(self, values=None, shard_targets=None, **changes):
        folder = self.root / "main"
        folder.mkdir(exist_ok=True)
        run = dict(self.run_data, id=7, event="push", head_sha="parent", head_branch="main", conclusion="success")
        run.update(changes)
        (folder / "run.json").write_text(json.dumps(run))
        write_jobs(folder, 1, jobs(run, {}))
        with patch.dict(os.environ, GITHUB_EVENT_NAME="push", SOURCE_HEAD="parent"):
            for key in ("builder", "docs", *timing.SHARDS, "arm", "examples"):
                ident = dict(revision="parent", run_attempt="1", run_id="7")
                target = "gateway" if key == "builder" else key
                venue = self.groups[target]["venue"]
                cases = {target: values if key == "shard-2" and values is not None else {"steady": .25}}
                if key == "shard-0":
                    cases.update({k: {"steady": .25} for k in ("integration-0", "integration-1")})
                if key == "shard-2" and shard_targets:
                    cases.update(shard_targets)
                group = profile.measurement(ident, venue, cases, profile.SELECTION)
                subject = key if key in ("arm", "examples") else "workspace"
                dest = folder / ("timing-" + subject)
                dest.mkdir(exist_ok=True)
                (dest / (key + ".json")).write_text(json.dumps({key: group}))

    def report(self, records=None, now=447):
        if records is None:
            records = jobs(self.run_data, self.durations)
        (self.root / "run.json").write_text(json.dumps(self.run_data))
        write_jobs(self.root, self.run_data["run_attempt"], records)
        (self.folder / "result.json").write_text(json.dumps(self.groups))
        self.summary.write_text("")
        with patch.object(timing, "datetime", wraps=datetime) as clock, redirect_stdout(io.StringIO()):
            clock.now.return_value = datetime.fromtimestamp(now, timezone.utc)
            timing.report()
        return self.summary.read_text()

    def test_selected_physical_jobs_include_each_join_once(self):
        rust = timing.graph("pull_request", dict(MARKDOWN, run_rust="true"))
        full = timing.graph("pull_request", FULL)
        self.assertEqual(full, timing.graph("pull_request", {}))
        self.assertEqual((len(rust) + 1, len(full) + 1), (18, 20))
        self.assertEqual(full.keys() - rust.keys(), {"deny", "otel"})
        for job in ("package", "cli", "gateway", "host-and-broker", "otel"):
            self.assertEqual(full[job], ("changes",))
        self.assertIn("gateway", full["test"])
        self.assertTrue({"package", "cli", "host-and-broker", "dekopon-brokerd"} <= set(full["quality"]))

    def test_finish_table_uses_the_last_shard_even_without_measurements(self):
        self.groups.clear()
        self.durations.update({"package": 24, "cli": 30, "gateway": 62, "host-and-broker": 99})
        rows = jobs(self.run_data, self.durations)
        for row in rows:
            if row["name"] == "Rust test shard (0)":
                row.update(started_at=stamp(200), completed_at=stamp(210))
        result = self.report(rows)
        for name, duration, finish in (("package crates", 24, "00:28"), ("CLI smoke tests", 30, "00:34"),
                                       ("Rust tests (gateway)", 62, "01:06"), ("host-and-broker)", 99, "01:43"),
                                       ("Rust test shard (0)", 10, "03:30")):
            self.assertIn(f"{name} | {duration}s | 1970-01-01 00:{finish}", result)
        self.assertNotIn("Rust test shard (2)", result)
        self.assertIn("Test timings unavailable", result)

    def test_joined_attempts_and_comparison_with_separate_main_examples(self):
        self.history()
        main = self.root / "main"
        run = timing.read(main / "run.json")
        rows = jobs(run, {})
        write_jobs(main, 1, [*rows, dict(rows[0], name="provider examples")])
        run["run_attempt"] = 2
        (main / "run.json").write_text(json.dumps(run))
        write_jobs(main, 2, [row for row in jobs(run, {}) if row["name"] == "package crates"])
        self.durations["package"] = 500
        self.record("examples", {"steady": 8.25})
        first = jobs(self.run_data, self.durations)
        write_jobs(self.root, 1, first)
        self.run_data.update(run_attempt=2, run_started_at=stamp(510))
        os.environ["GITHUB_RUN_ATTEMPT"] = "2"
        rerun = {timing.NAMES[key] for key in ("package", "gateway", "host-and-broker")}
        second = [row for row in jobs(self.run_data, self.durations, dispatch=511) if row["name"] in rerun]
        for key in ("gateway", "docs", "examples", "dekopon-broker", "dekopon-broker-host"):
            self.groups[key]["identity"]["run_attempt"] = "2"
        self.assertIn("Estimated wall change +2.00s", self.report(second))
        for key in ("docs", "examples", "dekopon-broker", "dekopon-broker-host"):
            with self.subTest(key=key), patch.dict(self.groups[key]["identity"], run_attempt="1"):
                self.assertIn(f"attempt for {key}", self.report(second))

    def test_slowdown_new_slow_case_deletion_and_rename_change_the_longest_path(self):
        self.history({"old": 3, "deleted": 2, "steady": 1})
        self.record("shard-2", {"steady": 5, "renamed": 3, "new": 12})
        summary = self.report()
        for text in ("Elapsed 447s", "dispatch wait 4s", "434s · changes → builder → shard-2 → test → quality",
                     "Added 2 (+15.00s), removed 2 (-5.00s)", "9 shared tests (+4.00s)",
                     "Estimated wall change +3.50s", "removed shard-2::old", "added shard-2::renamed",
                     "+12.00s added shard-2::new", "-2.00s removed shard-2::deleted",
                     "+4.00s shared shard-2::steady", "1 over 10s"):
            self.assertIn(text, summary)

    def test_split_target_rename_or_deletion_keeps_totals_without_guessing_a_job(self):
        self.durations["shard-1"] = 200
        for slow, replacement in (("z", {"renamed": 12}), ("a", {"renamed": 12}), ("z", {})):
            with self.subTest(slow=slow, replacement=replacement):
                self.history(shard_targets={"gateway_lib": {slow: 2, "middle": 1, "old": 12}})
                self.record("shard-1", {"steady": .25}, gateway_lib={slow: 2})
                self.record("shard-2", {"steady": .25}, gateway_lib={"middle": 1, **replacement})
                summary = self.report()
                added = "1 (+12.00s)" if replacement else "0 (+0.00s)"
                for text in ("477s · changes → builder → shard-1 → test → quality",
                             f"{16 + len(replacement)} active tests measured",
                             f"Added {added}, removed 1 (-12.00s)", "11 shared tests (+0.00s)",
                             "-12.00s removed gateway_lib::old",
                             "Estimated wall change unavailable", "target is split across jobs"):
                    self.assertIn(text, summary)
                self.assertNotRegex(summary, r"Estimated wall change [+-]")
                if replacement:
                    self.assertIn("+12.00s added gateway_lib::renamed", summary)

    def test_removed_integration_target_keeps_deltas_without_reusing_mains_shard(self):
        old = "sample:test:old:crates/sample/tests/old.rs"
        new = "sample:test:new:crates/sample/tests/new.rs"
        self.history(shard_targets={old: {"case": 12}})
        self.durations.update({"integration-0": 20, "integration-1": 15})
        for replacement in ({}, {new: {"case": 12}}):
            with self.subTest(replacement=replacement):
                self.record("integration-0", {"steady": 1.25}, **replacement)
                summary = self.report()
                added = "1 (+12.00s)" if replacement else "0 (+0.00s)"
                for text in ("434s · changes → builder → shard-2 → test → quality",
                             f"{14 + len(replacement)} active tests measured",
                             f"Added {added}, removed 1 (-12.00s)", "9 shared tests (+1.00s)",
                             f"-12.00s removed {old}::case", "+1.00s shared integration-0::steady",
                             "Estimated wall change unavailable", "removed target has no PR job"):
                    self.assertIn(text, summary)
                self.assertNotRegex(summary, r"Estimated wall change [+-]")
                if replacement:
                    self.assertIn(f"+12.00s added {new}::case", summary)
                else:
                    self.assertNotIn(new, summary)

    def test_deletion_uses_the_targets_only_pr_job(self):
        self.history(shard_targets={"library": {"steady": 1, "old": 12}})
        self.record("shard-1", {"steady": .25}, library={"steady": 1})
        self.durations["shard-1"] = 200
        self.assertIn("Estimated wall change -3.00s", self.report())

    def test_cold_build_and_dispatch_spike_do_not_charge_a_slow_unchanged_test(self):
        self.record("shard-2", {"steady": 35})
        self.history({"steady": 35})
        for builder, wait in ((444, 4), (244, 204)):
            self.durations["builder"] = builder
            result = self.report(jobs(self.run_data, self.durations, dispatch=wait), now=647)
            self.assertIn(f"dispatch wait {wait}s", result)
            self.assertIn(f"Longest execution path {builder + 190}s", result)
            self.assertIn("1 over 10s", result)
            self.assertIn("9 shared tests (+0.00s)", result)
            self.assertIn("Estimated wall change +0.00s", result)

    def test_slow_arm_group_and_missing_history_or_output_exit_successfully(self):
        self.record("dekopon-brokerd-integration", {f"case_{n}": 54 if n < 17 else .1 for n in range(142)})
        self.assertIn("Base timings unavailable", self.report())
        for data, message in ((self.groups, "17 over 10s"), ({}, "missing or unexpected timing groups"),
                              (None, "Test timings unavailable")):
            (self.folder / "result.json").write_text(json.dumps(data))
            result = subprocess.run([sys.executable, "-I", timing.__file__], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(message, result.stdout)
            self.assertIn("estimated wall time unavailable", result.stdout)

    def test_markdown_and_queue_ignore_unselected_tests_even_on_dispatch_spike(self):
        self.groups = {}
        for event, flags in (("pull_request", MARKDOWN), ("merge_group", FULL)):
            self.run_data["event"] = event
            os.environ.update(GITHUB_EVENT_NAME=event, FLAGS=json.dumps(flags))
            rows = jobs(self.run_data, {"lint": 95}, flags, dispatch=350)
            self.assertCountEqual([row["name"] for row in rows],
                                  [timing.NAMES[key] for key in ("changes", "lint", "release_check", "quality")])
            result = self.report(rows)
            for text in ("dispatch wait 350s", "96s · lint → quality", "No Rust tests selected"):
                self.assertIn(text, result)
            self.assertIn("missing job timing", self.report(rows[:-1]))

    def test_missing_optimized_data_keeps_comparable_workspace_results(self):
        self.history()
        del self.groups["dekopon-brokerd-units"]
        result = self.report()
        self.assertIn("timings unavailable for dekopon-brokerd-units", result)
        self.assertIn("Estimated wall change +0.00s", result)

    def test_missing_job_output_keeps_elapsed_time(self):
        self.report()
        (self.root / "jobs-1.json").unlink()
        self.summary.write_text("")
        result = subprocess.run([sys.executable, "-I", timing.__file__], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Elapsed", result.stdout)
        self.assertIn("dispatch wait unavailable", result.stdout)
        self.assertIn("jobs-1.json", result.stdout)

    def test_stale_partial_or_incompatible_measurement_is_reported_as_missing(self):
        group = self.groups["shard-2"]
        for obj, change in ((group["identity"], {"revision": "proposal"}), (group, {"event": "push"}),
                            (group, {"lock": "different"}), (group, {"roster": "changed"}),
                            (group["venue"], {"rustc": "new"}), (group["venue"], {"arch": "aarch64"}),
                            (group["cases"]["shard-2"], {"steady": None}), (group, {"extra": True})):
            with self.subTest(change=change), patch.dict(obj, change):
                self.assertIn("Test timings unavailable", self.report())

    def test_partial_rerun_copies_keep_the_original_measurement_and_dispatch(self):
        first = jobs(self.run_data, self.durations)
        write_jobs(self.root, 1, first)
        self.run_data.update(run_attempt=2, run_started_at=stamp(509))
        os.environ["GITHUB_RUN_ATTEMPT"] = "2"
        second = [dict(row, run_attempt=2, created_at=stamp(510)) for row in first]
        for row in second:
            if row["name"] == timing.NAMES["shard-2"]:
                row.update(started_at=stamp(516), completed_at=stamp(673))
        self.assertIn("attempt for shard-2", self.report(second, now=695))
        self.groups["shard-2"]["identity"]["run_attempt"] = "2"
        result = self.report(second, now=695)
        self.assertIn("dispatch wait 7s · attempt 2", result)
        self.assertIn("active tests", result)

    def test_only_compatible_main_measurements_at_the_tested_parent_are_used(self):
        for change in ({"head_sha": "older"}, {"event": "pull_request"}, {"head_branch": "other"},
                       {"conclusion": "failure"}):
            self.history(**change)
            self.assertIn("expected a successful main push", self.report())
        self.history()
        with patch.dict(os.environ, SOURCE_BASE=""):
            self.assertIn("first parent", self.report())
        self.groups["arm"]["venue"]["rustc"] = "different"
        self.assertIn("incompatible base", self.report())

    def test_duplicate_or_oversized_measurements(self):
        path = self.root / "fixture.json"
        path.write_text('{"group": {}, "group": {}}')
        with self.assertRaisesRegex(ValueError, "duplicate key"):
            timing.read(path)
        with path.open("wb") as stream:
            stream.truncate(9 * 1024 * 1024)
        with self.assertRaisesRegex(ValueError, "exceeds"):
            timing.read(path)
