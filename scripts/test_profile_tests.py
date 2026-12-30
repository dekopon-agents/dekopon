import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("profile-tests.py")
SPEC = importlib.util.spec_from_file_location("profile_tests", SCRIPT)
profile = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(profile)


def case(name, ignored=False, kind="test"):
    return {"name": name, "kind": kind, "ignored": ignored}


def summary(passed=0, failed=0, ignored=0, filtered=0):
    status = "FAILED" if failed else "ok"
    return (f"test result: {status}. {passed} passed; {failed} failed; {ignored} ignored; 0 measured; "
            f"{filtered} filtered out; finished in 0.10s\n")


class FixtureTests(unittest.TestCase):
    def test_a_missing_built_provider_names_the_command_that_builds_it(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            script = root / "ci/fetch-external-provider-components.sh"
            script.parent.mkdir()
            script.write_text((SCRIPT.parents[1] / script.relative_to(root)).read_text())
            report, _ = profile.fixtures(root, None)
        self.assertFalse(report["ready"])
        missing = root / "examples/providers/gateway-control-provider.wasm"
        self.assertIn(f"gateway-control-provider.wasm: missing {missing}", report["errors"])
        self.assertIn("run ci/fetch-external-provider-components.sh examples/providers", report["errors"])


class HarnessTests(unittest.TestCase):
    def test_rejects_child_start_before_its_summary_can_be_split(self):
        output = """running 2 tests
running 1 test
test install::log_file::tests::a_partial_write_before_an_error_counts_toward_the_ceiling ... test exporter::tests::settings_reject_endpoints_the_http_transport_cannot_use ... ok
ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 48 filtered outtest install::log_file::tests::an_oversized_record_is_refused_without_writing ... ok
; finished in 0.01s
""" + summary(passed=2)
        cases = [case("exporter::tests::settings_reject_endpoints_the_http_transport_cannot_use"),
                 case("install::log_file::tests::an_oversized_record_is_refused_without_writing")]
        with self.assertRaisesRegex(profile.ProfileError, "stdout line 2.*child.*stdout"):
            profile.parse_harness(output.encode(), cases)

    def test_broker_log_can_follow_a_complete_case_before_its_newline(self):
        log = '{"timestamp":"2026-12-12T10:20:22Z","level":"INFO","message":"loaded","target":"broker"}'
        output = "running 1 test\ntest one ... ok" + log + "\n\n" + summary(passed=1)
        outer = profile.parse_harness(output.encode(), [case("one")])
        self.assertEqual(outer["cases"], [{"name": "one", "status": "passed"}])
        for damaged in [output.replace("ok{", "{"), output.replace("ok{", "FAILED{"),
                        output.replace(log, log[:-1]), output.replace(log, log + "test one ... ok")]:
            with self.subTest(damaged=damaged), self.assertRaises(profile.ProfileError):
                profile.parse_harness(damaged.encode(), [case("one")])

    def test_rejects_duplicate_unrelated_names_even_with_matching_summary(self):
        output = "running 2 tests\ntest one ... ok\ntest one ... ok\n" + summary(passed=2)
        with self.assertRaisesRegex(profile.ProfileError, "all expected cases"):
            profile.parse_harness(output.encode(), [case("one"), case("two")])

    def test_reports_failed_and_ignored_cases_without_conflating_execution(self):
        output = ("running 2 tests\ntest one ... FAILED\ntest two ... ignored, unsupported\n\n"
                  "failures:\n    one\n\n" + summary(failed=1, ignored=1))
        outer = profile.parse_harness(output.encode(), [case("one"), case("two", ignored=True)])
        self.assertEqual(outer["status"], "FAILED")
        self.assertEqual(outer["cases"], [{"name": "one", "status": "failed"},
                                          {"name": "two", "status": "ignored"}])

    def test_expected_panic_decoration_preserves_identity(self):
        chunks = [b"running 1 test\ntest raises - should panic", b" ... ", b"ok\n", summary(passed=1).encode()]
        outer = profile.parse_harness(b"".join(chunks), [case("raises")])
        observed, = outer["cases"]
        self.assertEqual(observed["name"], "raises")

    def test_serial_case_accepts_inherited_child_stdout_on_start_line(self):
        output = ('running 1 test\ntest launches_daemon ... {"message":"broker.started"}\n'
                  '{"message":"broker.stopped"}\nok\n' + summary(passed=1, filtered=1))
        outer = profile.parse_harness(output.encode(), [case("another"), case("launches_daemon")],
                                      selected_name="launches_daemon")
        self.assertEqual(outer["cases"], [{"name": "launches_daemon", "status": "passed"}])

    def test_exact_selection_reconciles_filtered_count(self):
        output = "running 1 test\ntest one ... ok\n" + summary(passed=1, filtered=1)
        cases = [case("one"), case("two")]
        outer = profile.parse_harness(output.encode(), cases, selected_name="one")
        self.assertEqual(outer["filtered"], 1)
        with self.assertRaisesRegex(profile.ProfileError, "selection"):
            profile.parse_harness(output.replace("1 filtered", "0 filtered").encode(), cases, selected_name="one")

    def test_parallel_cases_have_independent_timings_even_in_a_single_read(self):
        output = """{"type":"suite","event":"started","test_count":2}
{"type":"test","event":"started","name":"one"}
{"type":"test","event":"started","name":"two"}
{"message":"child stdout"}
{"type":"test","event":"ok","name":"two","exec_time":0.1}
{"type":"test","event":"ok","name":"one","exec_time":0.3}
{"type":"suite","event":"ok","passed":2,"ignored":0,"failed":0,"measured":0,"filtered_out":0,"exec_time":0.32}
"""
        roster = [case("one"), case("two")]
        result = profile.timed_harness(output, roster)
        self.assertEqual({row["name"]: row["observed_s"] for row in result["cases"]}, {"one": .3, "two": .1})
        for broken in ("null", "true", "-1", "NaN", "1e90"):
            with self.subTest(broken=broken):
                result = profile.timed_harness(output.replace("0.3}", broken + "}"), roster)
                self.assertEqual(result["cases"][1], {"name": "one", "status": "passed"})
        for damaged in (output.replace("two", "one"), output.splitlines()[0], output.replace("two", "new")):
            with self.assertRaises(profile.ProfileError):
                profile.timed_harness(damaged, roster)


class SelectionTests(unittest.TestCase):
    def test_listing_distinguishes_ignored_and_detects_missing_names(self):
        all_cases = profile.list_cases("suite::a: test\nsuite::b: test\n\n2 tests, 0 benchmarks\n")
        ignored = profile.list_cases("suite::b: test\n\n1 test, 0 benchmarks\n")
        binaries = [{"id": "example"}]
        evidence = {"binaries": [{"id": "example", "jobs": [{"listing": all_cases}, {"listing": ignored}]}],
                    "errors": []}
        profile.attach_listings(binaries, evidence)
        self.assertEqual(binaries[0]["cases"], [case("suite::a"), case("suite::b", ignored=True)])
        with self.assertRaisesRegex(profile.ProfileError, "listing counts disagree"):
            profile.list_cases("suite::b: test\n\n2 tests, 0 benchmarks\n")

    def test_artifacts_keep_explicit_examples_and_unambiguous_full_ids(self):
        root = Path("/repo")
        manifest = str(root / "crate/Cargo.toml")
        targets = [{"name": "demo", "kind": ["test"], "test": True, "src_path": str(root / "crate/tests/demo.rs")},
                   {"name": "demo", "kind": ["example"], "test": True, "src_path": str(root / "crate/examples/demo.rs")}]
        metadata = {"workspace_members": ["id"], "packages": [
            {"name": "crate", "manifest_path": manifest, "id": "id", "targets": targets}
        ]}
        messages = [{"reason": "compiler-artifact", "package_id": "id", "target": target,
                     "executable": f'/repo/target/{target["kind"][0]}', "features": ["one"],
                     "profile": {"test": True}} for target in targets]
        binaries, broker = profile.workspace_artifacts(metadata, messages, root)
        self.assertIsNone(broker)
        self.assertEqual([binary["kind"] for binary in binaries], ["example", "test"])
        self.assertEqual(binaries[0]["cwd"], "crate")
        self.assertEqual(binaries[0]["features"], ["one"])
        with self.assertRaisesRegex(profile.ProfileError, "expected one binary"):
            profile.match_binaries(binaries, "demo")
        self.assertEqual(profile.match_binaries(binaries, binaries[0]["id"]), {binaries[0]["id"]})
        with self.assertRaisesRegex(profile.ProfileError, "Cargo omitted tested examples"):
            profile.workspace_artifacts(metadata, messages[:1], root)


class RunnerTests(unittest.TestCase):
    def test_runner_preserves_cargo_cwd_and_environment_and_records_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            package = root / "crate with spaces"
            package.mkdir()
            binary = root / "test binary"
            binary.write_text(f"#!{sys.executable}\n" + """
import os
from pathlib import Path
import sys
print("running 1 test", flush=True)
print("diagnostic on stderr", file=sys.stderr)
passed = Path.cwd() == Path(os.environ["TEST_EXPECTED_CWD"]) and os.environ["TEST_PASS"] == "yes"
print("test case ... " + ("ok" if passed else "FAILED"))
print("test result: " + ("ok. 1 passed; 0 failed" if passed else "FAILED. 0 passed; 1 failed")
      + "; 0 ignored; 0 measured; 0 filtered out; finished in 0.10s")
sys.exit(0 if passed else 101)
""")
            binary.chmod(0o700)
            for passes in (True, False):
                directory = root / str(passes)
                directory.mkdir()
                request = directory / "runner.json"
                env = dict(os.environ, TEST_EXPECTED_CWD=str(package), TEST_PASS="yes" if passes else "no",
                           LD_LIBRARY_PATH=str(root), DYLD_FALLBACK_LIBRARY_PATH=str(root))
                bash = profile.shutil.which("bash")
                profile.write_json(request, {"root": str(root), "mode": "profile", "fixture_environment": {},
                                             "bash": str(Path(bash).resolve()), "binaries": {
                    str(binary): {"id": "crate:test:demo:crate/tests/demo.rs", "slot": "001", "selected": True,
                                  "cwd": package.name, "cases": [case("case")]}
                }})
                status = subprocess.run((sys.executable, str(SCRIPT), "_runner", str(request), str(binary)),
                                        cwd=package, env=env, capture_output=True, text=True)
                self.assertEqual(status.returncode, 0 if passes else 1, status.stderr)
                job, = profile.load_json(directory / "001/result.json")["jobs"]
                self.assertEqual(job["exit_code"], 0 if passes else 101)
                self.assertEqual(job["outer"]["status"], "ok" if passes else "FAILED")
                self.assertEqual(job["outer"]["cases"], [{"name": "case", "status": "passed" if passes else "failed"}])
                self.assertEqual((directory / job["stderr"]).read_text(), "diagnostic on stderr\n")


class TimingTests(unittest.TestCase):
    def test_ranked_profile_median_uses_only_successful_observations(self):
        jobs = [{"case": None, "exit_code": exit_code, "wall_s": wall_s}
                for exit_code, wall_s in [(101, 0.02), (0, 8), (101, 0.02), (0, 9), (101, 0.02)]]
        report = {"kind": "profile", "status": "incomplete", "errors": [], "binaries": [{"id": "demo"}],
                  "runs": [{"binaries": [{"id": "demo", "jobs": [job]}]} for job in jobs]}
        markdown = profile.report_markdown(report)
        self.assertIn("| demo | 8.5000 | 8.0000–9.0000 | 2/5 |", markdown)
        self.assertEqual(len(report["runs"]), 5)

    def test_attribution_retains_timings_only_for_passing_cases(self):
        binary = {"id": "demo", "cases": [case("slow"), case("failed"), case("ignored", ignored=True)]}
        output = """{"type":"suite","event":"started","test_count":3}
{"type":"test","event":"started","name":"slow"}
{"type":"test","event":"ok","name":"slow","exec_time":10}
{"type":"test","event":"started","name":"failed"}
{"type":"test","event":"failed","name":"failed","exec_time":0.01}
{"type":"test","event":"started","name":"ignored"}
{"type":"test","event":"ignored","name":"ignored"}
{"type":"suite","event":"failed","passed":1,"ignored":1,"failed":1,"measured":0,"filtered_out":0}
"""
        job = {"case": None, "exit_code": 101, "outer": profile.timed_harness(output, binary["cases"])}
        report = {"kind": "attribute", "status": "incomplete", "errors": [], "binaries": [binary],
                  "runs": [{"binaries": [{"id": "demo", "jobs": [job]}]}]}
        self.assertEqual(profile.timing_rows(report),
                         [("demo", "slow", profile.elapsed_stats([10]), 1), ("demo", "failed", None, 0)])


class ComparisonTests(unittest.TestCase):
    def sample(self, times):
        return {
            "provenance": {**dict.fromkeys(("host", "os_release", "cpu_count", "rustc", "cargo", "selection",
                                           "lock_sha256", "environment", "revision"), "same"), "git_status": []},
            "binaries": [{"id": "demo", "features": [], "cases": [case("demo")]}],
            "fixtures": {"files": {"wasm": {"sha256": "same"}}},
            "runs": [{"errors": [], "cargo": {"exit_code": 0}, "binaries": [
                {"id": "demo", "jobs": [{"case": None, "exit_code": 0, "wall_s": time}]}
            ]} for time in times],
        }

    def test_comparison_uses_paired_savings_and_rejects_population_mismatch(self):
        baseline = self.sample([3.0, 4.0, 3.0])
        candidate = self.sample([2.0, 3.5, 7.0])
        result = profile.compare(baseline, candidate)["whole_binary_execution"]
        self.assertEqual(result["pairs_s"], [1.0, 0.5, -4.0])
        self.assertEqual(result["execution_wins"], 2)
        self.assertEqual(result["savings"]["median_s"], 0.5)
        self.assertEqual(result["savings"]["mad_s"], 0.5)
        candidate["binaries"][0]["cases"][0]["ignored"] = True
        with self.assertRaisesRegex(profile.ProfileError, "selected binaries and cases"):
            profile.compare(baseline, candidate)

    def test_comparison_rejects_an_incomplete_iteration(self):
        candidate = self.sample([2.0])
        candidate["runs"][0]["binaries"] = []
        with self.assertRaisesRegex(profile.ProfileError, "missing whole-binary"):
            profile.compare(self.sample([3.0]), candidate)

    def test_comparison_reports_dirty_trees_even_with_identical_revisions(self):
        baseline = self.sample([3.0])
        candidate = self.sample([2.0])
        candidate["provenance"]["git_status"] = [" M tests/demo.rs"]
        compared = profile.compare(baseline, candidate)
        self.assertEqual(compared["baseline_git_status"], [])
        self.assertEqual(compared["candidate_git_status"], [" M tests/demo.rs"])

    def test_comparison_rejects_cargo_profile_override_and_effective_build_changes(self):
        baseline = self.sample([3.0])
        candidate = self.sample([2.0])
        baseline["provenance"]["environment"] = profile.profile_environment({})
        candidate["provenance"]["environment"] = profile.profile_environment({"CARGO_PROFILE_TEST_OPT_LEVEL": "2"})
        with self.assertRaisesRegex(profile.ProfileError, "incompatible environment"):
            profile.compare(baseline, candidate)
        candidate["provenance"]["environment"] = baseline["provenance"]["environment"]
        candidate["binaries"][0]["build_profile"] = {"opt_level": "2"}
        with self.assertRaisesRegex(profile.ProfileError, "incompatible Cargo build profiles"):
            profile.compare(baseline, candidate)


if __name__ == "__main__":
    unittest.main()
