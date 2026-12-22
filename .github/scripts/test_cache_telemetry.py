"""Synthetic offline Actions attempts. The workflow integration fixtures use yq v4."""

from datetime import datetime, timedelta, timezone
from functools import cache
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import cache_telemetry as telemetry


SCRIPT = Path(telemetry.__file__)
PRIMARY = "cargo-registry-v1-Linux-" + "a" * 64
PREFIX = "cargo-registry-v1-Linux-" + "b" * 64
TARGETS = {"X64": "x86_64-unknown-linux-gnu", "ARM64": "aarch64-unknown-linux-gnu"}


@cache
def workflow(name):
    path = SCRIPT.parents[1] / "workflows" / f"{name}.yml"
    return json.loads(subprocess.check_output(["yq", "-o=json", "explode(.)", path]))


def stats(hits=6, misses=2, errors=0):
    return {"stats": {
        "compile_requests": 11, "requests_not_cacheable": 3,
        "cache_hits": {"counts": {"Rust": hits}, "adv_counts": {"rustc": hits}},
        "cache_misses": {"counts": {"Rust": misses}}, "cache_errors": {"counts": {"Rust": errors}},
        "cache_read_errors": 0, "cache_write_errors": 0, "cache_timeouts": 0, "cache_writes": 2,
        "cache_read_hit_duration": {"secs": 1, "nanos": 250000000},
    }}


def environment(job, run=1, hit="true", arch="X64", **values):
    if job in ("quality_checks", "test_build"):
        source, event, ref = "ci", "pull_request", "refs/pull/1/merge"
    elif job in ("linux-artifacts", "optimized-artifacts"):
        source, event, ref = "release", "push", "refs/tags/v1.0.0"
    else:
        source, event, ref = "cache-warm", "push", "refs/heads/main"
    env = dict(GITHUB_JOB=job, GITHUB_WORKFLOW=workflow(source)["name"], GITHUB_RUN_ID=str(run),
               GITHUB_RUN_ATTEMPT="1", GITHUB_SHA="c" * 40, GITHUB_EVENT_NAME=event, GITHUB_REF=ref,
               RUNNER_ARCH=arch, WORK_RESULT="success", CACHE_HIT=hit, RESTORE_RESULT="success",
               PRIMARY_KEY=PRIMARY, MATCHED_KEY={"true": PRIMARY, "false": PREFIX, "": ""}[hit])
    if event == "pull_request":
        env["PR_HEAD"] = "d" * 40
    if job == "registry":
        env.update(REGISTRY_KIB="1024", REGISTRY_ALLOWED="true", SAVE_RESULT="success")
    if job == "release-dependencies" or source == "release":
        env["CACHE_TARGET"] = TARGETS[arch]
    env.update(workflow(source)["jobs"][job].get("env", {}))
    env.update(values)
    return env


def stamp(seconds):
    return (datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)).isoformat()


def step(name, seconds, conclusion="success"):
    return dict(name=name, started_at=stamp(0), completed_at=stamp(seconds), conclusion=conclusion)


def attempt(env, seconds, counters=None, steps=()):
    row = telemetry.snapshot(env, counters)
    start = 0 if row["event"] == "main" else 600
    name, restore = telemetry.JOBS[row["job"]]
    job = dict(name=name.format(row["target"]), head_sha=row["head"], run_id=row["run"],
               run_attempt=row["attempt"], labels=[row["runner"]], status="completed",
               conclusion=row["work_result"], created_at=stamp(start - 90), started_at=stamp(start),
               completed_at=stamp(start + seconds),
               steps=[step(restore, 12 if env["CACHE_HIT"] else 1, env["RESTORE_RESULT"]), *steps])
    if "sccache" in row["caches"]:
        job["steps"].append(step("Configure compiler cache", 2))
    return row, job


def pilot(*attempts):
    rows, jobs = zip(*attempts)
    return telemetry.report(list(rows), list(reversed(jobs)))


def comparison(report, kind):
    return next(item for item in report["comparisons"] if item["kind"] == kind)


def checks(seconds, job="quality_checks"):
    return [step(name, seconds) for name in telemetry.COMPILE.get(job, ())]


class OfflineCacheEvidence(unittest.TestCase):
    def test_registry_window_charges_transfers_and_main_once_across_attempts(self):
        writer = attempt(environment("registry", 10, ""), 60, steps=[step("Save Cargo registry", 15)])
        window = [writer]
        for run, event in [(20, "pull_request"), (30, "merge_group")]:
            window.append(attempt(environment("quality_checks", run, "", GITHUB_EVENT_NAME=event),
                                  300, stats(), checks(42)))
            window.append(attempt(environment("quality_checks", run, GITHUB_RUN_ATTEMPT="2",
                                              GITHUB_EVENT_NAME=event), 180, stats(), checks(20)))
        report = pilot(*window)
        cost = comparison(report, "registry")
        self.assertEqual((cost["pairs"], cost["reads_after_warming"], cost["warmer_minutes"]), (2, 2, 1))
        self.assertAlmostEqual(cost["net_runner_minutes"], (264 - 22 - 60) / 60)
        self.assertAlmostEqual(cost["compile_minutes_saved"], 264 / 60)
        self.assertAlmostEqual(cost["restore_minutes_saved"], -22 / 60)
        self.assertEqual(report["runner_minutes"], 17)
        self.assertEqual(writer[0]["caches"]["registry"]["save_s"], 15)
        self.assertEqual(window[2][0]["caches"]["registry"]["restore_s"], 12)
        self.assertEqual(window[2][0]["compile_s"], 120)
        self.assertEqual(window[2][0]["queue_s"], 90)
        self.assertEqual({(g["event"], g["outcome"]) for g in report["cohorts"] if g["kind"] == "registry"},
                         {("main", "cold"), ("pull_request", "cold"), ("pull_request", "exact"),
                          ("merge_group", "cold"), ("merge_group", "exact")})

    def test_prefix_can_cost_more_than_it_saves(self):
        result = pilot(attempt(environment("registry", 1, "", PRIMARY_KEY=PREFIX), 120,
                               steps=[step("Save Cargo registry", 15)]),
                       attempt(environment("quality_checks", 2, ""), 180, stats(), checks(25)),
                       attempt(environment("quality_checks", 3, "false"), 120, stats(), checks(15)))
        prefix = result["attempts"][2]["caches"]["registry"]
        self.assertEqual((prefix["outcome"], prefix["matched_key"]), ("partial", PREFIX))
        self.assertEqual(comparison(result, "registry")["compile_minutes_saved"], 1)
        self.assertAlmostEqual(comparison(result, "registry")["net_runner_minutes"], -71 / 60)

    def test_registry_archive_sizes_require_unambiguous_matching_keys_and_times(self):
        row, job = attempt(environment("registry", hit="false"), 60, steps=[step("Save Cargo registry", 15)])
        prefix = dict(key=PREFIX, ref="refs/heads/main", created_at=stamp(-90), size_in_bytes=45000)
        saved = dict(prefix, key=PRIMARY, created_at=stamp(10), size_in_bytes=57000)
        with tempfile.TemporaryDirectory() as directory:
            artifact, jobs, caches = (Path(directory) / name for name in ("snapshot", "jobs", "caches"))
            artifact.write_text(json.dumps(row))
            jobs.write_text(json.dumps({"jobs": [job]}))
            caches.write_text(json.dumps({"actions_caches": [saved, prefix, {"key": "excluded"}]}))
            output = subprocess.check_output([sys.executable, SCRIPT, "report", artifact,
                                              "--jobs", jobs, "--caches", caches])
            self.assertNotIn(b"excluded", output)
            cache = json.loads(output)["attempts"][0]["caches"]["registry"]
            self.assertEqual((cache["restore_bytes"], cache["save_bytes"], cache["directory_bytes"]),
                             (45000, 57000, 1024 * 1024))
        for entries in ([prefix, prefix], [dict(prefix, created_at=stamp(70)), dict(saved, created_at=stamp(-1))],
                        [dict(prefix, ref="refs/heads/other"), dict(saved, size_in_bytes="57000")]):
            telemetry.complete(row, [job], entries)
            self.assertIsNone(row["caches"]["registry"]["restore_bytes"])
            self.assertIsNone(row["caches"]["registry"]["save_bytes"])

    def test_stats_follow_the_job_and_do_not_count_advanced_breakdowns_twice(self):
        result = pilot(attempt(environment("stable"), 60, stats()),
                       attempt(environment("test_build", 2, COMPILE_SECONDS="67.1", GATEWAY_SECONDS="10"),
                               150, stats(0, 8), [step("Test documentation", 15)]),
                       attempt(environment("test_build", 3, COMPILE_SECONDS="17.1"), 90, stats(8, 0)))
        build = result["attempts"][1]
        self.assertEqual((build["compile_s"], build["gateway_s"], build["doctest_s"]), (67.1, 10, 15))
        self.assertEqual([row["caches"]["sccache"]["hit_rate"] for row in result["attempts"]], [.75, 0, 1])
        self.assertAlmostEqual(comparison(result, "sccache")["net_runner_minutes"], -10 / 60)
        cache = telemetry.compiler_cache(stats(errors=1))
        self.assertEqual([cache[k] for k in ("requests", "hits", "misses", "non_cacheable", "errors",
                                             "hit_rate", "read_hit_sum_s")], [11, 6, 2, 3, 1, .75, 1.25])
        for fixture in (None, {}, stats(0, 0), stats("6"), stats(-1), stats(True)):
            with self.subTest(fixture=fixture):
                self.assertIsNone(telemetry.compiler_cache(fixture)["hit_rate"])

    def test_prewarmed_stock_tag_and_optimized_namespaces_stay_target_specific(self):
        window = []
        for arch, target in TARGETS.items():
            writer = attempt(environment("release-dependencies", 1, "false", arch), 180, steps=[
                step("Warm release CLI dependencies", 110), step("Post Cache Linux release dependencies", 28)])
            stock = attempt(environment("linux-artifacts", 2, "true", arch), 90,
                            steps=[step("Build CLIs", 50)])
            optimized = attempt(environment("optimized-artifacts", 2, "false", arch), 230)
            window.extend([writer, stock, optimized])
        report = pilot(*window)
        self.assertEqual(len(report["cohorts"]), 6)
        for row, _ in window:
            archive = row["caches"]["dependencies"]
            key = "linux-release-v1-" + TARGETS[row["arch"]]
            if row["job"] == "optimized-artifacts":
                key += "-wasmtime-optimization"
            self.assertEqual(archive["namespace"], key)
            if row["job"] == "release-dependencies":
                self.assertEqual(archive["post_s"], 28)
                self.assertIsNone(archive["save_s"])
            elif row["job"] == "linux-artifacts":
                self.assertEqual((row["event"], archive["outcome"], row["compile_s"]), ("tag", "exact", 50))
            else:
                self.assertEqual(archive["outcome"], "non-exact/unknown")
        self.assertEqual([group["warmers"] for group in report["comparisons"]], [1, 0, 1, 0])
        self.assertEqual([group["reads_after_warming"] for group in report["comparisons"]], [1, 0, 1, 0])
        self.assertTrue(all(item["net_runner_minutes"] is None for item in report["comparisons"]))

    def test_release_upload_changes_only_runner_time_on_each_gnu_target(self):
        for arch in TARGETS:
            for upload in (10, 20):
                with self.subTest(arch=arch, upload=upload):
                    report = pilot(
                        attempt(environment("release-dependencies", 1, "false", arch), 180,
                                steps=[step("Post Cache Linux release dependencies", 28)]),
                        attempt(environment("linux-artifacts", 2, "false", arch), 307 + upload,
                                steps=[step("Build CLIs", 295), step("Upload CLI archive", upload)]),
                        attempt(environment("linux-artifacts", 2, "true", arch, GITHUB_RUN_ATTEMPT="2"), 142,
                                steps=[step("Build CLIs", 120), step("Upload CLI archive", 10)]))
                    cost = comparison(report, "dependencies")
                    self.assertEqual(cost["target"], TARGETS[arch])
                    self.assertEqual(cost["baseline"], "non-exact/unknown")
                    self.assertEqual((cost["pairs"], cost["warmer_minutes"]), (1, 3))
                    self.assertAlmostEqual(cost["compile_minutes_saved"] * 60, 175)
                    self.assertAlmostEqual(cost["net_runner_minutes"] * 60, -5)
                    self.assertAlmostEqual(report["runner_minutes"] * 60, 629 + upload)

    def test_ci_overhead_is_excluded_but_selected_transfers_count_on_both_sides(self):
        for job, kind, writer, overhead in (
            ("test_build", "dependencies", "test-dependencies", "Upload shard-0"),
            ("test_build", "sccache", "stable", "Upload shard-0"),
            ("quality_checks", "registry", "registry", "Install Rust provider target"),
            ("quality_checks", "sccache", "stable", "Install Rust provider target"),
        ):
            saves = {"test-dependencies": [step("Post Cache Rust test dependencies", 20)],
                     "registry": [step("Save Cargo registry", 15)], "stable": []}
            warmer = attempt(environment(writer, 1, "false"), 60, stats(), saves[writer])
            hit = {"dependencies": "false", "registry": "", "sccache": "true"}[kind]
            restore = "Configure compiler cache" if kind == "sccache" else telemetry.JOBS[job][1]
            for delay in (10, 20):
                with self.subTest(job=job, kind=kind, delay=delay):
                    cold = attempt(environment(job, 2, hit, COMPILE_SECONDS="120"), 160 + delay,
                                   stats(0, 8) if kind == "sccache" else stats(),
                                   [*checks(20, job), step(overhead, delay)])
                    warm = attempt(environment(job, 3, COMPILE_SECONDS="60"), 110,
                                   stats(8, 0) if kind == "sccache" else stats(),
                                   [*checks(10, job), step(overhead, 10)])
                    report = pilot(warmer, cold, warm)
                    net = -11 if kind == "registry" else 0
                    self.assertAlmostEqual(report["runner_minutes"] * 60, 330 + delay)
                    self.assertAlmostEqual(comparison(report, kind)["net_runner_minutes"] * 60, net)
                    transfer = next(s for s in cold[1]["steps"] if s["name"] == restore)
                    transfer["completed_at"] = stamp(telemetry.elapsed(transfer) + 7)
                    self.assertAlmostEqual(comparison(pilot(warmer, cold, warm), kind)["net_runner_minutes"] * 60,
                                           net + 7)
                    warm[1]["steps"].append(step("Post " + restore, 11))
                    self.assertAlmostEqual(comparison(pilot(warmer, cold, warm), kind)["net_runner_minutes"] * 60,
                                           net + 7 - 11)

    def test_missing_phase_or_transfer_withholds_net_and_keeps_observed_time(self):
        for missing in ("compile", "restore", "post", "save", "save step"):
            with self.subTest(missing=missing):
                writer = attempt(environment("registry", 1, ""), 60, steps=[step("Save Cargo registry", 15)])
                cold = attempt(environment("quality_checks", 2, ""), 240, stats(), checks(30))
                warm = attempt(environment("quality_checks", 3), 120, stats(),
                               [*checks(15), step("Post Restore Cargo registry", 5)])
                if missing == "save step":
                    writer[1]["steps"].pop()
                else:
                    timings = {"compile": cold[1]["steps"][1], "restore": warm[1]["steps"][0],
                               "post": warm[1]["steps"][-2], "save": writer[1]["steps"][1]}
                    timings[missing]["completed_at"] = None
                report = pilot(writer, cold, warm)
                cost = comparison(report, "registry")
                self.assertIsNone(cost["net_runner_minutes"])
                self.assertEqual((report["runner_minutes"], cost["warmer_minutes"]), (7, 1))
                self.assertEqual((cost["baseline_minutes"], cost["warm_minutes"]), (4, 2))
                self.assertEqual([row["queue_s"] for row in report["attempts"]], [90, 90, 90])

    def test_workspace_archive_needs_matching_compiler_work(self):
        writer = attempt(environment("test-dependencies", 1, "false"), 60, stats(),
                         [step("Post Cache Rust test dependencies", 20)])
        baseline = attempt(environment("test_build", 2, "false", COMPILE_SECONDS="240"), 300, stats())
        exact = attempt(environment("test_build", 3, COMPILE_SECONDS="60"), 120, stats())
        exact[1]["steps"][0] = step("Restore Rust test dependencies", 42)
        cost = comparison(pilot(writer, baseline, exact), "dependencies")
        self.assertAlmostEqual(cost["net_runner_minutes"], 1.5)
        self.assertAlmostEqual(cost["restore_minutes_saved"], -.5)
        exact[0]["caches"]["sccache"]["requests"] += 1
        self.assertIsNone(comparison(pilot(writer, baseline, exact), "dependencies")["net_runner_minutes"])

    def test_sccache_excludes_unrelated_archive_transfers(self):
        for name in ("quality_checks", "test_build"):
            with self.subTest(job=name):
                writer = attempt(environment("stable"), 60, stats())
                checks = [step(label, 15 if i == 0 else 12)
                          for i, label in enumerate(telemetry.COMPILE.get(name, ()))]
                cold = attempt(environment(name, 2, COMPILE_SECONDS="75"), 300, stats(0, 8), checks)
                warm = attempt(environment(name, 3, COMPILE_SECONDS="75"), 120, stats(8, 0), checks)
                restore = telemetry.JOBS[name][1]
                cold[1]["steps"][0] = step(restore, 192)

                def net():
                    return comparison(pilot(writer, cold, warm), "sccache")["net_runner_minutes"]

                self.assertEqual(net(), -1)
                self.assertEqual((cold[0]["compile_s"], warm[0]["compile_s"]), (75, 75))
                cold[1]["steps"][:1] = [step(restore, 162), step("Post " + restore, 30)]
                self.assertEqual(net(), -1)
                cold[1]["steps"][1]["completed_at"] = None
                self.assertIsNone(net())
                del cold[1]["steps"][:2]
                self.assertIsNone(net())

    def test_archive_savings_exclude_compiler_actions_and_require_comparable_reads(self):
        writer = attempt(environment("registry", 1, ""), 60, steps=[step("Save Cargo registry", 15)])
        cold = attempt(environment("quality_checks", 2, ""), 300, stats(),
                       [*checks(15), step("Post Configure compiler cache", 180)])
        warm = attempt(environment("quality_checks", 3), 120, stats(), checks(15))
        self.assertAlmostEqual(comparison(pilot(writer, cold, warm), "registry")["net_runner_minutes"], -71 / 60)
        for seconds in (None, 180):
            cold[0]["caches"]["sccache"]["read_hit_sum_s"] = seconds
            self.assertIsNone(comparison(pilot(writer, cold, warm), "registry")["net_runner_minutes"])

    def test_missing_writer_or_consumer_snapshot_preserves_cost_and_blocks_estimate(self):
        window = [attempt(environment("stable", 1), 60, stats()),
                  attempt(environment("test-dependencies", 1, "false"), 180, stats()),
                  attempt(environment("quality_checks", 2), 300, stats(0, 8), checks(40)),
                  attempt(environment("quality_checks", 3), 180, stats(8, 0), checks(20)),
                  attempt(environment("test_build", 4, COMPILE_SECONDS="240"), 300, stats(0, 8)),
                  attempt(environment("test_build", 5, COMPILE_SECONDS="120"), 180, stats(8, 0))]
        rows, jobs = map(list, zip(*window))
        self.assertEqual(comparison(telemetry.report(rows, jobs), "sccache")["net_runner_minutes"], 0)
        for dropped in ([1], [0], [2, 3], [4, 5]):
            with self.subTest(dropped=dropped):
                report = telemetry.report([r for i, r in enumerate(rows) if i not in dropped], jobs)
                self.assertEqual(report["runner_minutes"], 20)
                cost = comparison(report, "sccache")
                self.assertIsNone(cost["net_runner_minutes"])
                self.assertEqual((cost["warmers"], cost["warmer_minutes"]), (2, 4))
                self.assertEqual(len(report["missing_snapshots"]), len(dropped))

    def test_missing_release_evidence_only_affects_its_target_and_attempt(self):
        window = []
        for arch in TARGETS:
            window.extend([
                attempt(environment("release-dependencies", 1, "false", arch), 60,
                        steps=[step("Post Cache Linux release dependencies", 30)]),
                attempt(environment("linux-artifacts", 2, "false", arch), 300, steps=[step("Build CLIs", 270)]),
                attempt(environment("linux-artifacts", 2, "true", arch, GITHUB_RUN_ATTEMPT="2"), 120,
                        steps=[step("Build CLIs", 90)]),
            ])
        rows, jobs = map(list, zip(*window))
        jobs.extend([dict(jobs[0], run_id=3, conclusion="skipped"), dict(jobs[1], name="build unrelated")])
        for dropped in (3, 4, 5):
            report = telemetry.report(rows[:dropped] + rows[dropped + 1:], jobs)
            self.assertEqual(report["runner_minutes"], 16)
            costs = {item["arch"]: item["net_runner_minutes"] for item in report["comparisons"]}
            self.assertEqual(costs, {"X64": 2, "ARM64": None})
            self.assertEqual(len(report["missing_snapshots"]), 1)
            self.assertEqual(report["missing_snapshots"][0]["attempt"], rows[dropped]["attempt"])

    def test_jobs_alone_count_registry_and_optimized_attempts_without_inventing_hits(self):
        _, registry = attempt(environment("registry"), 120)
        _, optimized = attempt(environment("optimized-artifacts", 2, arch="ARM64"), 240)
        with tempfile.TemporaryDirectory() as directory:
            page = Path(directory) / "jobs"
            page.write_text(json.dumps({"jobs": [registry, optimized, registry]}))
            output = subprocess.check_output([sys.executable, SCRIPT, "report", "--jobs", page])
        report = json.loads(output)
        self.assertEqual((report["runner_minutes"], report["cohorts"]), (6, []))
        self.assertEqual(len(report["missing_snapshots"]), 2)
        cost = comparison(report, "dependencies")
        self.assertTrue(cost["namespace"].endswith("-wasmtime-optimization"))
        self.assertIsNone(cost["net_runner_minutes"])

    def test_confounded_unknown_or_unmatched_attempts_have_no_net_estimate(self):
        for change in ("other cache", "stats missing", "errors", "failed", "commit", "event",
                       "no writer", "writer too late", "no runtime", "oversize"):
            with self.subTest(change=change):
                writer = attempt(environment("registry", 1, ""), 90, steps=[step("Save Cargo registry", 15)])
                cold = attempt(environment("quality_checks", 2, ""), 300, stats(), checks(45))
                exact = attempt(environment("quality_checks", 3), 120, stats(), checks(15))
                if change == "other cache":
                    exact = attempt(environment("quality_checks", 3), 120, stats(8, 0), checks(15))
                elif change == "stats missing":
                    exact = attempt(environment("quality_checks", 3), 120, steps=checks(15))
                elif change == "errors":
                    exact = attempt(environment("quality_checks", 3), 120, stats(errors=1), checks(15))
                elif change == "failed":
                    exact[1]["conclusion"] = "failure"
                elif change == "commit":
                    exact[0]["commit"] = "e" * 40
                elif change == "event":
                    exact[0]["event"] = "merge_group"
                elif change == "writer too late":
                    writer[1]["completed_at"] = stamp(700)
                elif change == "no runtime":
                    exact[1]["completed_at"] = None
                elif change == "oversize":
                    writer[0]["caches"]["registry"]["save"] = "skipped-oversize"
                rows = [cold, exact] if change == "no writer" else [cold, exact, writer]
                cost = comparison(pilot(*rows), "registry")
                self.assertIsNone(cost["net_runner_minutes"])
                if change in {"writer too late", "oversize", "no writer"}:
                    self.assertEqual(cost["reads_after_warming"], 0)

    def test_restore_failure_skip_cancellation_and_missing_timings(self):
        for job, kind in (("registry", "registry"), ("test_build", "dependencies")):
            for outcome in ("failure", "skipped", "cancelled"):
                row, _ = attempt(environment(job, RESTORE_RESULT=outcome, WORK_RESULT="failure"), 40)
                self.assertEqual(row["caches"][kind]["outcome"], outcome)
                self.assertIsNone(row["caches"][kind]["restore_bytes"])
                self.assertIsNone(row["run_s"])
                self.assertIsNone(row["conclusion"])
        for hit in ("false", ""):
            env = environment("test-dependencies", hit=hit)
            self.assertEqual(telemetry.snapshot(env, None)["caches"]["dependencies"]["outcome"],
                             "non-exact/unknown")
        env = environment("registry", hit="", REGISTRY_KIB="524289", REGISTRY_ALLOWED="false",
                          SAVE_RESULT="skipped")
        archive = telemetry.snapshot(env, None)["caches"]["registry"]
        self.assertEqual((archive["directory_bytes"], archive["save"]), (524289 * 1024, "skipped-oversize"))
        self.assertIsNone(archive["save_bytes"])
        exact = telemetry.snapshot(dict(env, CACHE_HIT="true", MATCHED_KEY=PRIMARY), None)
        self.assertEqual(exact["caches"]["registry"]["save"], "skipped")

    def test_retries_and_missing_or_ambiguous_jobs_cannot_supply_timings(self):
        row, job = attempt(environment("test_build", GITHUB_RUN_ATTEMPT="2"), 110, stats())
        for page in ([], [dict(job, run_attempt=1)], [job, job], [dict(job, status="in_progress")],
                     [dict(job, labels=["ubuntu-24.04-arm"])], [dict(job, head_sha="e" * 40)]):
            telemetry.complete(row, page)
            self.assertIsNone(row["run_s"])
        with self.assertRaises(ValueError):
            telemetry.report([row, row], [job])
        with self.assertRaises(ValueError):
            telemetry.report([dict(row, version=2)], [job])

    def test_small_cohorts_show_range_and_median_only(self):
        rows = [attempt(environment("quality_checks", i), seconds, stats())
                for i, seconds in enumerate([70, 65, 80], start=1)]
        group = pilot(*rows)["cohorts"][0]
        self.assertEqual(group["n"], 3)
        self.assertEqual(group["run_s"], {"n": 3, "p50": 70, "range": [65, 80], "p95": None})
        self.assertEqual(telemetry.distribution(range(1, 21))["p95"], 19)

    def test_failed_build_survives_summary_failure_and_report_reads_only_numeric_evidence(self):
        for summary_fails in (False, True):
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                summary = root if summary_fails else root / "summary"
                env = environment("test_build", WORK_RESULT="failure", RUNNER_TEMP=directory,
                                  GITHUB_OUTPUT=str(root / "output"), GITHUB_STEP_SUMMARY=str(summary),
                                  UNRELATED="excluded")
                with patch.object(telemetry, "read_stats", return_value=dict(stats(), private="excluded")):
                    if summary_fails:
                        with self.assertRaises(IsADirectoryError):
                            telemetry.record(env)
                    else:
                        telemetry.record(env)
                        self.assertIn("failure", summary.read_text())
                        self.assertNotIn("excluded", summary.read_text())
                artifact = root / "rust-cache.json"
                self.assertLess(artifact.stat().st_size, 4096)
                self.assertNotIn("excluded", artifact.read_text())
                self.assertEqual((root / "output").read_text(), "ready=true\n")
                _, job = attempt(env, 110)
                page = root / "jobs.json"
                page.write_text(json.dumps({"jobs": [dict(job, unrelated="excluded")]}))
                output = subprocess.check_output([sys.executable, SCRIPT, "report", artifact, "--jobs", page])
                self.assertNotIn(b"excluded", output)
                row = json.loads(output)["attempts"][0]
                self.assertEqual((row["work_result"], row["conclusion"]), ("failure", "failure"))

    def test_missing_compiler_binary_or_invalid_json_does_not_lose_archive_result(self):
        for error in (FileNotFoundError(), subprocess.TimeoutExpired("sccache", 5), ValueError()):
            with patch.object(subprocess, "check_output", side_effect=error):
                row = telemetry.snapshot(environment("quality_checks"), telemetry.read_stats())
            self.assertIsNone(row["caches"]["sccache"]["outcome"])
            self.assertEqual(row["caches"]["registry"]["outcome"], "exact")

    def test_numeric_stats_command_uses_json_without_forwarding_raw_output(self):
        with patch.object(subprocess, "check_output", return_value=json.dumps(stats()).encode()) as command:
            self.assertEqual(telemetry.compiler_cache(telemetry.read_stats())["hits"], 6)
            self.assertEqual(command.call_args.args[0], ["sccache", "--show-stats", "--stats-format", "json"])

    def test_registry_guard_outputs_feed_the_record(self):
        steps = workflow("cache-warm")["jobs"]["registry"]["steps"]
        guard = next(step for step in steps if step.get("id") == "registry-size")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / ".cargo/registry/index").mkdir(parents=True)
            output = root / "output"
            du = root / "du"
            du.write_text("#!/bin/sh\necho '524289 index'\n")
            du.chmod(0o755)
            subprocess.run(["bash", "-c", guard["run"]], check=True, capture_output=True,
                           env=dict(HOME=directory, GITHUB_OUTPUT=str(output), PATH=directory + ":/usr/bin:/bin"))
            values = dict(line.split("=") for line in output.read_text().splitlines())
            self.assertEqual(values, {"size_kib": "524289", "save": "false"})
            env = steps[-2]["env"]
            self.assertEqual(env["REGISTRY_KIB"], "${{ steps.registry-size.outputs.size_kib }}")
            self.assertEqual(env["REGISTRY_ALLOWED"], "${{ steps.registry-size.outputs.save }}")
            self.assertEqual(env["SAVE_RESULT"], "${{ steps.registry-save.outcome }}")

    def test_workflow_steps_are_opt_in_and_preserve_the_work_result(self):
        for source, names in [("ci", ["quality_checks", "test_build"]),
                              ("cache-warm", ["registry", "stable", "test-dependencies", "release-dependencies"]),
                              ("release", ["linux-artifacts", "optimized-artifacts"])]:
            for name in names:
                job = workflow(source)["jobs"][name]
                steps = {s["name"]: s for s in job["steps"]}
                display, restore = telemetry.JOBS[name]
                self.assertEqual(job["name"].replace("${{ matrix.target }}", "{}"), display)
                for label in telemetry.COMPILE.get(name, ()):
                    self.assertIn(label, steps)
                if name in telemetry.SCCACHE_JOBS:
                    self.assertIn("Configure compiler cache", steps)
                capture, upload = job["steps"][-2:]
                self.assertEqual(capture["run"], "python3 .github/scripts/cache_telemetry.py record")
                self.assertIn("vars.RUST_CACHE_TELEMETRY == 'true'", capture["if"])
                self.assertEqual(capture["env"]["WORK_RESULT"], "${{ job.status }}")
                self.assertEqual(capture["env"]["RESTORE_RESULT"], "${{ steps." + steps[restore]["id"] + ".outcome }}")
                self.assertEqual(capture["env"]["CACHE_HIT"], "${{ steps." + steps[restore]["id"] + ".outputs.cache-hit }}")
                if restore == "Restore Cargo registry":
                    for key in ("PRIMARY", "MATCHED"):
                        self.assertEqual(capture["env"][key + "_KEY"],
                                         "${{ steps.cargo-cache.outputs.cache-" + key.lower() + "-key }}")
                if name == "test_build":
                    build = steps["Compile, inventory and package workspace tests"]
                    self.assertEqual(build["env"]["MEASURE_CACHE_PHASES"], "${{ vars.RUST_CACHE_TELEMETRY }}")
                    for phase in ("COMPILE_SECONDS", "GATEWAY_SECONDS"):
                        self.assertEqual(capture["env"][phase],
                                         "${{ steps." + build["id"] + ".outputs." + phase.lower() + " }}")
                for action in (capture, upload):
                    self.assertTrue(action["continue-on-error"])
                    self.assertIn("always()", action["if"])
                self.assertIn("steps.evidence.outputs.ready", upload["if"])
                self.assertEqual(upload["with"]["path"], "${{ runner.temp }}/rust-cache.json")
                self.assertLessEqual(upload["with"]["retention-days"], 7)
                self.assertIn("github.run_attempt", upload["with"]["name"])
                self.assertIn("runner.arch", upload["with"]["name"])
                if source == "release":
                    self.assertIn("runner.os == 'Linux'", capture["if"])
                if source != "cache-warm":
                    self.assertFalse(steps[restore].get("continue-on-error"))
                    if "shared-key" in steps[restore]["with"]:
                        self.assertEqual(steps[restore]["with"]["save-if"], "false")
                for matrix in job.get("strategy", {}).get("matrix", {}).get("include", [{}]):
                    target = matrix.get("target", TARGETS["X64"])
                    arch = next(a for a, t in TARGETS.items() if t == target)
                    row = telemetry.snapshot(environment(name, arch=arch), None)
                    self.assertEqual(row["runner"], matrix.get("os", job["runs-on"]))
                    if "dependencies" in row["caches"]:
                        key = steps[restore]["with"]["shared-key"].replace("${{ matrix.target }}", target)
                        self.assertEqual(row["caches"]["dependencies"]["namespace"], key)
                    else:
                        self.assertTrue(steps[restore]["with"]["key"].startswith("cargo-registry-v1-"))


if __name__ == "__main__":
    unittest.main()
