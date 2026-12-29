from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import ci_timing as timing
from test_profile_tests import profile


ROOT = Path(__file__).resolve().parents[1]
FULL = {f"run_{key}": "true" for key in ("rust", "chart", "build", "docs", "otel")}
DOCS = dict(dict.fromkeys(FULL, "false"), run_docs="true")


def stamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def jobs(run, durations, flags=FULL, prefix="", dispatch=4):
    return [dict(name=prefix + timing.NAMES[key], run_id=run["id"], run_attempt=run["run_attempt"],
                 head_sha=run["head_sha"], conclusion="success", created_at=stamp(0), started_at=stamp(dispatch),
                 completed_at=stamp(dispatch + durations.get(key, 1)),
                 labels=["ubuntu-24.04-arm" if key in (*timing.ARM, "arm") else "ubuntu-24.04"])
            for key in timing.graph(run["event"], flags)]


class ReplayTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.out = self.root / "output"
        self.summary = self.root / "summary"
        self.folder = self.root / "timings"
        self.folder.mkdir()
        self.run_data = dict(id=14, event="pull_request", run_attempt=1, head_sha="proposal",
                             created_at=stamp(0), run_started_at=stamp(0))
        env = patch.dict(os.environ, GITHUB_RUN_ID="14", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA="tested",
                         SOURCE_HEAD="proposal", SOURCE_BASE="parent", GITHUB_EVENT_NAME="pull_request",
                         GITHUB_OUTPUT=str(self.out), GITHUB_STEP_SUMMARY=str(self.summary),
                         TIMINGS=str(self.folder), FLAGS=json.dumps(FULL), GITHUB_REPOSITORY="owner/demo")
        env.start()
        self.addCleanup(env.stop)
        digest = patch.object(profile, "sha256", return_value="locked")
        digest.start()
        self.addCleanup(digest.stop)
        self.groups = {}
        for key in (*timing.GROUPS, *timing.SHARDS, *timing.AUX):
            self.record(key, {"steady": .25})
        self.durations = {"changes": 7, "builder": 244, "shard-2": 157, "test": 20}
        self.limits = dict(test_seconds=10, workflow_seconds=300, execution={"pull_request": 450}, tests={})

    def record(self, key, values, samples=None):
        arm = timing.AUX.get(key) in (*timing.ARM, "arm")
        venue = dict(os="Linux", arch="aarch64" if arm else "x86_64", rustc="pinned", cpus=4, threads=None)
        ident = dict(revision="tested", run_attempt="1", run_id="14")
        self.groups[key] = profile.measurement(ident, venue, {key: values}, profile.SELECTION, samples or {})

    def report(self, records=None, previous=None, mode="report", expected_exit=None):
        if records is None:
            records = jobs(self.run_data, self.durations)
        (self.folder / "result.json").write_text(json.dumps(self.groups))
        self.summary.write_text("")
        self.out.write_text("")
        with patch.object(timing, "api", return_value=self.run_data), \
                patch.object(timing, "jobs_for", side_effect=timing.jobs_for if mode == "bootstrap" else None,
                             return_value=records), \
                patch.object(timing, "history", return_value=previous,
                             side_effect=ValueError("not captured") if previous is None else None), \
                patch.object(timing, "policy", return_value=self.limits), \
                patch.object(timing, "datetime", wraps=datetime) as clock, \
                patch("sys.argv", ["ci_timing.py", mode]), redirect_stdout(io.StringIO()):
            clock.now.return_value = datetime.fromtimestamp(447, timezone.utc)
            if expected_exit is None:
                timing.main()
            else:
                self.assertEqual(timing.check(), expected_exit)
        return self.summary.read_text()

    def test_summary_separates_dispatch_test_changes_and_selected_path(self):
        self.record("shard-2", {"steady": 5, "renamed": 3, "new": 4})
        previous = {"shard-2::old": (3, "shard-2"), "shard-2::deleted": (2, "shard-2"),
                    "shard-2::steady": (1, "shard-2")}
        for key in (*timing.GROUPS, *timing.SHARDS):
            if key != "shard-2":
                previous[("doc:" if key == "docs" else "") + key + "::steady"] = (.25, key)
        for key in ("examples", "arm"):
            previous[key + ":" + key + "::steady"] = (.25, key)
        summary = self.report(previous=previous)
        self.assertEqual(self.report(previous=dict(reversed(list(previous.items())))), summary)
        for text in ("Service MISS", "447s / 300s", "dispatch wait 4s", "428s / 450s",
                     "changes → builder → shard-2 → test", "Added 2 (+7.00s), removed 2 (-5.00s)",
                     "shared tests (+4.00s)", "Estimated wall change +1.50s", "removed shard-2::old",
                     "added shard-2::renamed"):
            self.assertIn(text, summary)
        self.assertEqual(self.out.read_text(), "replay=false\n")

    def test_only_a_reviewed_raise_applies_and_no_run_earns_an_increase(self):
        self.record("shard-2", {"legacy": 18}, {"shard-2::legacy": [18, 19, 17, 18, 9]})
        self.limits["tests"]["shard-2::legacy"] = 15
        os.environ["TEST_BUDGET"] = json.dumps(dict(self.limits, test_seconds=99, tests={}))
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, r"shard-2::legacy: median 18.00s .*\+5.00s vs base.*"
                                                    r"\+3.00s above 15s at scripts/test-budget.json#tests.*"
                                                    r"gh run rerun 14"):
                self.report(previous={"shard-2::legacy": (13, "shard-2")})
            self.assertEqual(self.out.read_text(), "")
        failure = self.report(previous={"shard-2::legacy": (13, "shard-2")}, expected_exit=1)
        self.assertIn("**Timing check failed**", failure)
        self.assertIn("shard-2::legacy: median 18.00s (+5.00s vs base), +3.00s above 15s at "
                      "scripts/test-budget.json#tests.shard-2::legacy. Reproduce with gh run rerun 14.", failure)
        self.limits["tests"]["shard-2::legacy"] = 19
        self.record("shard-2", {"legacy": 18})
        self.assertIn("0 cases sampled", self.report())

    def test_new_case_one_stall_and_missing_selected_results(self):
        key = "arm:arm::new"
        self.record("arm", {"new": 12}, {key: [8, 8, 20, 8, 8]})
        self.assertIn("Base timings unavailable", self.report())
        self.record("arm", {"new": 12}, {key: [11, 12, 12, 9, 13]})
        with self.assertRaisesRegex(ValueError, r"arm:arm::new: median 12.00s .*\+2.00s above 10s .*#test_seconds"):
            self.report()
        self.record("arm", {"new": 12}, {key: [11, 12, 12, 9]})
        with self.assertRaisesRegex(ValueError, "missing five"):
            self.report()
        del self.groups["dekopon-brokerd-units"]
        with self.assertRaisesRegex(ValueError, "missing.*dekopon-brokerd-units"):
            self.report()

    def test_cold_cache_machine_slowdown_and_accumulated_small_additions(self):
        self.durations["shard-2"] += 24
        self.record("shard-2", {f"case_{i}": 1 for i in range(96)})
        self.assertIn("Estimated wall change +24.00s", self.report(previous={}))
        self.assertEqual(self.out.read_text(), "replay=true\n")
        os.environ["REPLAY"] = "true"
        for fresh, base in ((428, 420), (510, 504), (452, 449)):
            pair = jobs(self.run_data, self.durations)
            for side, seconds in (("base", base), ("head", fresh)):
                pair += jobs(self.run_data, {"lint": seconds}, prefix=f"Confirm {side} / ")
            if base == 449:
                with self.assertRaisesRegex(ValueError, r"confirmed execution excess \+2s"):
                    self.report(pair, mode="finish")
            else:
                self.assertIn("not confirmed", self.report(pair, mode="finish"))
        with self.assertRaisesRegex(ValueError, "missing successful job timing for Confirm head"):
            self.report(pair[:-1], mode="finish")

    def test_docs_and_queue_ignore_unselected_tests_even_on_dispatch_miss(self):
        self.groups = {}
        for event, flags in (("pull_request", DOCS), ("merge_group", FULL)):
            self.run_data["event"] = event
            os.environ.update(GITHUB_EVENT_NAME=event, FLAGS=json.dumps(flags))
            rows = jobs(self.run_data, {"lint": 95}, flags, dispatch=350)
            self.assertEqual(len(rows), 4 if event == "pull_request" else 3)
            result = self.report(rows)
            for text in ("Service MISS", "dispatch wait 350s", "95s / 300s", "No Rust tests selected"):
                self.assertIn(text, result)
            self.assertEqual(self.out.read_text(), "replay=false\n")
            with self.assertRaisesRegex(ValueError, "missing successful job timing"):
                self.report(rows[:-1])
            self.assertIn("Service MISS", self.summary.read_text())

    def test_bootstrap_cannot_grant_or_enforce_proposed_limits(self):
        self.record("gateway", {"new": 15})
        os.environ["RUNNER_TEMP"] = str(self.root)
        (self.root / "run.json").write_text(json.dumps(self.run_data))
        rows = jobs(self.run_data, {"lint": 480})
        (self.root / "jobs-1.json").write_text(json.dumps(dict(jobs=rows, total_count=len(rows))))
        report = self.report(mode="bootstrap")
        self.assertIn("No trusted base policy", report)
        self.assertIn("480s / 450s", report)
        self.assertIn("10s default: 1.", report)
        self.assertEqual(self.out.read_text(), "replay=false\n")

    def test_queue_confirms_its_own_wall_overrun_without_test_jobs(self):
        self.run_data["event"] = "merge_group"
        os.environ["GITHUB_EVENT_NAME"] = "merge_group"
        self.groups = {}
        rows = jobs(self.run_data, {"lint": 322})
        self.assertIn("322s / 300s", self.report(rows))
        self.assertEqual(self.out.read_text(), "replay=true\n")
        os.environ["REPLAY"] = "true"
        rows += jobs(self.run_data, {"lint": 280}, prefix="Confirm base / ")
        rows += jobs(self.run_data, {"lint": 318}, prefix="Confirm head / ")
        result = self.report(rows, mode="finish", expected_exit=1)
        self.assertIn("Fresh selected execution 318s, matched base 280s (+38s)", result)
        self.assertIn("confirmed execution excess +18s at scripts/test-budget.json#workflow_seconds", result)

    def test_stale_partial_or_incompatible_measurement_is_refused(self):
        self.run_data["run_attempt"] = 2
        os.environ["GITHUB_RUN_ATTEMPT"] = "2"
        rows = jobs(self.run_data, self.durations)
        for row in rows:
            if row["name"] != timing.NAMES["shard-2"]:
                row["run_attempt"] = 1
        with self.assertRaisesRegex(ValueError, "attempt for shard-2"):
            self.report(rows)
        group = self.groups["shard-2"]
        group["identity"]["run_attempt"] = "2"
        self.assertIn("attempt 2", self.report(rows))
        for obj, change in ((group["identity"], {"revision": "proposal"}), (group, {"event": "push"}),
                            (group, {"lock": "different"}), (group, {"roster": "changed"}),
                            (group["venue"], {"rustc": "new"}), (group["venue"], {"arch": "aarch64"}),
                            (group["cases"]["shard-2"], {"steady": None})):
            with self.subTest(change=change), patch.dict(obj, change), self.assertRaises(ValueError):
                self.report(rows)

    def test_jobs_take_latest_measurement_per_job_with_a_bounded_lookback(self):
        newer = jobs(self.run_data, {})[0]
        older = jobs(self.run_data, {})
        run = dict(self.run_data, run_attempt=12)
        with patch.object(timing, "api", side_effect=[dict(total_count=len(batch), jobs=batch)
                                                    for batch in ([dict(newer, run_attempt=12)], older, [], [])]) as api:
            actual = timing.jobs_for(run)
        self.assertEqual(len(actual), len(older))
        self.assertEqual(actual[0]["run_attempt"], 12)
        self.assertEqual(api.call_count, 4)

    def test_partial_rerun_copies_keep_the_original_measurement_and_dispatch(self):
        first = jobs(self.run_data, self.durations)
        self.run_data.update(run_attempt=2, run_started_at=stamp(509))
        os.environ["GITHUB_RUN_ATTEMPT"] = "2"
        second = [dict(row, run_attempt=2, created_at=stamp(510)) for row in first]
        for row in second:
            if row["name"] == timing.NAMES["shard-2"]:
                row.update(started_at=stamp(516), completed_at=stamp(673))
        with patch.object(timing, "api", side_effect=[dict(jobs=rows, total_count=len(rows))
                                                     for rows in (second, first)]):
            records = timing.jobs_for(self.run_data)
        self.groups["shard-2"]["identity"]["run_attempt"] = "2"
        self.assertIn("dispatch wait 7s", self.report(records))
        self.groups["shard-2"]["identity"]["run_attempt"] = "1"
        with self.assertRaisesRegex(ValueError, "attempt for shard-2"):
            self.report(records)

    def test_base_artifacts_match_inputs_across_different_main_and_pr_layouts(self):
        main = dict(self.run_data, id=7, event="push", head_sha="parent")
        with patch.dict(os.environ, GITHUB_EVENT_NAME="push", SOURCE_HEAD="parent", SOURCE_BASE="older"):
            old = {}
            for key in ("builder", "docs", *timing.SHARDS, "arm", "examples"):
                ident = dict(revision="parent", run_attempt="1", run_id="7")
                venue = self.groups["gateway" if key == "builder" else key]["venue"]
                target = "gateway" if key == "builder" else key
                old[key] = profile.measurement(ident, venue.copy(), {target: {"steady": .25}}, profile.SELECTION, {})

        def download(command, **kwargs):
            self.assertEqual(command[3], "7")
            for key, group in old.items():
                subject = key if key in ("arm", "examples") else "workspace"
                dest = Path(command[-1], "timing-" + subject)
                dest.mkdir(exist_ok=True)
                (dest / (key + ".json")).write_text(json.dumps({key: group}))

        with patch.object(timing, "api", return_value={"workflow_runs": [main]}), \
                patch.object(timing, "jobs_for", return_value=jobs(main, {})), \
                patch.object(timing.subprocess, "run", side_effect=download):
            previous = timing.history("parent", self.groups)
            self.assertEqual(previous["gateway::steady"], (.25, "builder"))
            self.assertEqual(previous["arm:arm::steady"], (.25, "arm"))
            self.groups["gateway"]["venue"]["rustc"] = "different"
            with self.assertRaisesRegex(ValueError, "incompatible base"):
                timing.history("parent", self.groups)
            with self.assertRaisesRegex(ValueError, "no successful main measurements"):
                timing.history("other", self.groups)

    def test_malformed_policy_and_duplicate_or_oversized_measurements(self):
        timing.policy(ROOT / timing.BUDGET)
        path = self.root / "fixture.json"
        path.write_text(json.dumps(dict(self.limits, test_seconds=-1, execution={"typo": 350}, extra=1)))
        with self.assertRaisesRegex(ValueError, "extra.*typo.*test_seconds"):
            timing.policy(path)
        path.write_text('{"group": {}, "group": {}}')
        with self.assertRaisesRegex(ValueError, "duplicate key"):
            timing.read(path)
        with path.open("wb") as stream:
            stream.truncate(9 * 1024 * 1024)
        with self.assertRaisesRegex(ValueError, "exceeds"):
            timing.read(path)


class ConfirmationTests(unittest.TestCase):
    def test_only_suspects_run_together_and_work_is_capped(self):
        calls = []

        def observe(trial, names):
            calls.append((trial, names))
            return {key: 11 for key in names}

        limits = dict(test_seconds=10, tests={"slow": 15})
        with patch.dict(os.environ, TEST_BUDGET=json.dumps(limits)):
            result = profile.confirm({"slow": 15, "new": 12, "second": 11, "fast": .1, "ignored": None}, observe)
            self.assertEqual(calls, [(i, ["new", "second"]) for i in range(5)])
            self.assertEqual(result, {"new": [11] * 5, "second": [11] * 5})
            with self.assertRaisesRegex(profile.ProfileError, "more than 16"):
                profile.confirm({str(i): 11 for i in range(17)}, observe)
            with self.assertRaisesRegex(profile.ProfileError, "more than 16"):
                profile.confirm({"new": 11}, observe, already_sampled=16)
            with self.assertRaisesRegex(profile.ProfileError, "confirmation 1"):
                profile.confirm({"slow": 18}, lambda *_: {})
            self.assertEqual(len(calls), 5)
