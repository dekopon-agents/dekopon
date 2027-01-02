from collections import Counter
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().with_name("shard-tests.py")
SPEC = importlib.util.spec_from_file_location("shard_tests", SCRIPT)
shard = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(shard)
FIXTURES = {**shard.profile.FIXTURE_ENV, "DEKOPON_TEST_BROKERD": "target/debug/dekopon-brokerd"}
CASES = [{"name": "count", "kind": "test", "ignored": False},
         {"name": "ignored", "kind": "test", "ignored": True},
         {"name": "speed", "kind": "test", "ignored": False}]


def harness(active, ignored=(), filtered=0):
    events = [{"type": "suite", "event": "started", "test_count": len(active) + len(ignored)}]
    for name in (*active, *ignored):
        events.append({"type": "test", "event": "started", "name": name})
        events.append({"type": "test", "event": "ignored" if name in ignored else "ok",
                       "name": name, "exec_time": 0.02})
    events.append({"type": "suite", "event": "ok", "passed": len(active), "failed": 0, "ignored": len(ignored),
                   "measured": 0, "filtered_out": filtered, "exec_time": 0.05})
    return "".join(json.dumps(event) + "\n" for event in events)


HARNESS_OUTPUT = harness(["count", "speed"], ["ignored"])


class PartitionTests(unittest.TestCase):
    def test_native_execution_requires_original_fresh_executable_and_unfiltered_results(self):
        root = Path("/workspace")
        binary = {"id": shard.GATEWAY, "cases": CASES, "executable": "target/gateway"}
        artifact = {"reason": "compiler-artifact", "profile": {"test": True},
                    "fresh": True, "executable": str(root / binary["executable"])}
        output = HARNESS_OUTPUT.encode()
        result = shard.native_result(root, binary, [artifact], output)
        self.assertEqual(result["outer"]["passed"], 2)
        untimed = output.replace(b', "exec_time": 0.02', b'').replace(b', "exec_time": 0.05', b'')
        result = shard.native_result(root, binary, [artifact], untimed)
        self.assertEqual(result["outer"]["passed"], 2)
        with self.assertRaisesRegex(shard.Error, "exec_time for count"):
            shard.case_times(result["outer"]["cases"])
        for artifacts in [[], [artifact, artifact], [dict(artifact, fresh=False)],
                          [dict(artifact, executable="/different")]]:
            with self.assertRaises(shard.Error):
                shard.native_result(root, binary, artifacts, output)
        with self.assertRaises(shard.Error):
            shard.native_result(root, binary, [artifact], output.replace(b'"filtered_out": 0', b'"filtered_out": 1'))

    def test_partition_places_unknown_and_zero_weight_binaries_deterministically(self):
        self.assertEqual(shard.partition(["z", "new", "c", "b", "a"], 2,
                                         {"a": 4.0, "b": 3.0, "c": 0.0, "z": 0.0}),
                         [["a", "c", "z"], ["b", "new"]])


class GroupTests(unittest.TestCase):
    def test_build_output_harness_uses_the_cargo_profile_for_dynamic_libraries(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            target = root / "target"
            package = dict.fromkeys(shard.PKG_FIELDS)
            package.update(id="member", name="crate", version="2.1.0-beta", authors=["One", "Two"])
            metadata = {"target_directory": str(target), "workspace_members": ["member"], "packages": [package]}
            binary = {"package": "crate", "executable": str(target / "debug/build/crate/hash/out/harness")}
            messages = [{"reason": "build-script-executed", "package_id": "member",
                         "out_dir": str(target / "debug/out"), "linked_paths": [f"native={target}/native"]}]
            _, _, loader_dirs, _, packages = shard.cargo_runtime(root, metadata, messages, [binary])
            self.assertEqual(binary["profile_dir"], "target/debug")
            self.assertEqual(loader_dirs, ["target/native"])
            self.assertEqual(packages["crate"]["CARGO_PKG_VERSION_PRE"], "beta")
            self.assertEqual(packages["crate"]["CARGO_PKG_AUTHORS"], "One:Two")
            self.assertEqual(packages["crate"]["OUT_DIR"], str(target / "debug/out"))

    def test_workspace_plan_keeps_colliding_selectors_together_and_discovers_new_targets(self):
        root = Path("/workspace")

        def package(name, *targets):
            entries = []
            for kind, target, source in targets:
                entries.append({"kind": [kind], "name": target, "src_path": str(root / source),
                                "test": kind != "custom-build", "doctest": kind == "lib"})
            entries.append({"kind": ["example"], "name": "untested", "src_path": str(root / name / "demo.rs"),
                            "test": False, "doctest": False})
            return {"id": name, "name": name, "targets": entries}

        packages = [
            package("dekopon-gatewayd", ("lib", "dekopon_gatewayd", "crates/dekopon-gatewayd/src/lib.rs"),
                    ("test", "gateway", "crates/dekopon-gatewayd/tests/gateway.rs")),
            package("dekopon-brokerd", ("test", "integration", "broker/tests/integration.rs")),
            package("new", ("test", "gateway", "new/tests/gateway.rs"),
                    ("test", "integration", "new/tests/integration.rs"), ("bin", "integration", "new/main.rs"),
                    ("example", "integration", "new/demo.rs"), ("custom-build", "build-script", "new/build.rs")),
        ]
        groups = shard.group_plan(root, {"packages": packages, "workspace_members": [p["id"] for p in packages]})
        self.assertEqual(set(groups["libraries"]), {shard.GATEWAY_LIB, "new:bin:integration:new/main.rs"})
        self.assertEqual(set(groups["gateway"]), {shard.GATEWAY, "new:test:gateway:new/tests/gateway.rs"})
        self.assertEqual(set(groups["docs"]), {shard.GATEWAY_LIB})
        integrations = [groups[group] for group in shard.INTEGRATIONS]
        self.assertCountEqual([set(group) for group in integrations], [
            {"new:test:integration:new/tests/integration.rs",
             "dekopon-brokerd:test:integration:broker/tests/integration.rs"},
            {"new:example:integration:new/demo.rs"}])
        for name in ("gateway", "libraries", *shard.INTEGRATIONS):
            flags = shard.build_flags(groups, name)
            self.assertEqual(list(zip(flags, flags[1:])).count(("--test", "integration")), 1)

    def test_exact_batches_include_new_cases_and_reject_wrong_filtered_counts(self):
        binary = {"id": shard.GATEWAY_LIB, "cases": CASES}
        with patch.object(shard.profile, "load_json", return_value={"speed": 3, "ignored": 2}):
            batches = shard.gateway_batches(binary, 2)
        self.assertEqual(batches, [["speed"], ["ignored", "count"]])
        output = harness(["count"], ["ignored"], filtered=1).encode()
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            binary["executable"] = "program"

            def execute(command, cwd, env, stdout, stderr):
                self.assertEqual(command, (root / "program", *shard.profile.TIMING_FLAGS, "--exact", "ignored", "count"))
                stdout.write_bytes(output)
                return 0

            with patch.object(shard, "test_environment", return_value=(root, {})), \
                    patch.object(shard, "stream_binary", side_effect=execute) as stream:
                result = shard.run_binary(root, {}, binary, root, 0, subset=batches[1])
                stream.assert_called_once()
                with self.assertRaisesRegex(shard.Error, "empty exact subset"):
                    shard.run_binary(root, {}, binary, root, 0, subset=[])
            result["outer"]["filtered"] = 0
            with self.assertRaisesRegex(shard.Error, "roster"):
                shard.checked_results(binary, result, batches[1])

    def test_doctests_cover_each_workspace_library_and_all_harness_summaries(self):
        header = "   Doc-tests crate\n"
        passed = harness(["src/lib.rs - one (line 3)"])
        ignored = harness([], ["src/lib.rs - two (line 9)"])
        targets = {"id": "crate"}
        cases = shard.doc_results(header + passed + ignored, targets)["id"]
        self.assertEqual(shard.case_times(cases), {"src/lib.rs - one (line 3)": 0.02, "src/lib.rs - two (line 9)": None})
        for bad in (passed, header, header + passed * 2, (header + passed) * 2,
                    header + passed.replace('"passed": 1', '"passed": 2')):
            with self.subTest(bad=bad), self.assertRaises(shard.Error):
                shard.doc_results(bad, targets)

    def test_same_named_doctest_libraries_are_matched_by_rustdoc_source(self):
        targets = {"a:lib:common:a/src/lib.rs": "common", "b:lib:common:b/src/lib.rs": "common"}

        def section(package):
            return ("   Doc-tests common\n"
                    f"     Running `rustdoc --crate-name common --test {package}/src/lib.rs --test-run-directory /{package}`\n"
                    + harness([f"{package}/src/lib.rs - (line 1)"]))

        docs = shard.doc_results(section("b") + section("a"), targets)
        self.assertEqual({key: shard.case_times(rows) for key, rows in docs.items()},
                         {key: {key.split(":")[-1] + " - (line 1)": 0.02} for key in targets})
        for bad in (section("a") * 2, section("b") + section("c")):
            with self.assertRaisesRegex(shard.Error, "doctest target"):
                shard.doc_results(bad, targets)

    def test_optimized_pair_times_both_packages_and_fails_for_either(self):
        workflow = (SCRIPT.parents[1] / ".github/workflows/wasmtime-optimization.yml").read_text()
        step = workflow.split("      - name: Test optimized broker and component host\n")[1]
        body = textwrap.dedent(step.split("        run: |\n")[1].split("      - name:")[0])
        packages = ("dekopon-broker-host", "dekopon-broker")
        for failed in ("", *packages):
            with self.subTest(failed=failed):
                result = subprocess.run(
                    ["bash", "-eo", "pipefail", "-c",
                     'python3() { echo "$*" >&2; [[ "$4" != "$FAILED" ]]; }\n' + body],
                    env=dict(os.environ, PACKAGE="host-and-broker", FAILED=failed, RUNNER_TEMP="/tmp"),
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, int(bool(failed)), result.stderr)
                self.assertEqual(result.stderr.splitlines(), [
                    f"scripts/shard-tests.py cargo --group {name} --output /tmp/times cargo "
                    f"--config .cargo/wasmtime-optimization.toml test --locked --all-features -p {name}"
                    for name in packages
                ])
                if failed:
                    self.assertIn(f"::error::Optimized tests failed for {failed}", result.stdout)

    def test_timed_cargo_keeps_the_optimized_dependency_patch(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            manifest = root / "Cargo.toml"
            manifest.write_text('[workspace]\n[package]\nname="probe"\nversion="0.1.0"\nedition="2024"\n'
                                '[dev-dependencies]\ntiming-probe-dep="1"\n')
            (root / "src").mkdir()
            (root / "src/lib.rs").write_text("#[test] fn configured() { timing_probe_dep::probe() }")
            dep = root / "dep"
            dep.mkdir()
            (dep / "Cargo.toml").write_text('[package]\nname="timing-probe-dep"\nversion="1.0.0"\n'
                                           '[lib]\npath="lib.rs"\n')
            (dep / "lib.rs").write_text("pub fn probe() {}")
            config = root / "optimized.toml"
            config.write_text(f'[patch.crates-io]\ntiming-probe-dep={{path={json.dumps(str(dep))}}}\n')
            cargo = ("cargo", "--config", str(config))
            flags = ("--offline", "--manifest-path", str(manifest))
            subprocess.run([*cargo, "generate-lockfile", *flags], check=True)
            output = shard.profile.timed_cargo((*cargo, "test", "--locked", *flags))
            self.assertGreaterEqual(shard.cargo_cases(output)["probe:src/lib.rs"]["configured"], 0)

    def test_cargo_timings_disambiguate_common_sources_and_require_each_started_suite(self):
        first = "     Running unittests src/lib.rs (target/debug/deps/first-12a)\n"
        second = "     Running unittests src/lib.rs (target/debug/deps/second-123)\n"
        output = first + harness(["check"]) + second + harness(["check"])
        self.assertEqual(shard.cargo_cases(output),
                         {"first:src/lib.rs": {"check": .02}, "second:src/lib.rs": {"check": .02}})
        for damaged in (output + first, output + harness(["unexpected"]), first + harness(["check"]) + second):
            with self.assertRaises(shard.Error):
                shard.cargo_cases(damaged)

    def test_cargo_status_survives_missing_or_unrecognized_timing_output(self):
        with tempfile.TemporaryDirectory() as path:
            program = Path(path) / "cargo"
            for code in (0, 101):
                for output in ("", "x" * 100):
                    program.write_text(f"#!/bin/sh\necho {output}\nexit {code}\n")
                    program.chmod(0o700)
                    result = subprocess.run([sys.executable, str(SCRIPT), "cargo", "--group", "arm",
                                             "--output", path, str(program), "test"], capture_output=True, text=True)
                    if code:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("101", result.stderr)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertIn("timings unavailable", result.stderr)
                    self.assertFalse((Path(path) / "arm.json").exists())

    def test_slow_cases_share_one_cargo_invocation(self):
        names = [f"case_{n}" for n in range(142)]
        output = "     Running tests/integration/main.rs (target/debug/deps/integration-12a)\n"
        output += harness(names).replace('"exec_time": 0.02', '"exec_time": 54', 17)
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            args = shard.argparse.Namespace(group="dekopon-brokerd-integration", output=root, command=["cargo", "test"])
            with patch.object(shard.profile, "timed_cargo", return_value=output) as cargo, \
                    patch.object(shard, "identity", return_value={}), patch.object(shard, "venue", return_value={}), \
                    patch.object(shard.profile, "sha256", return_value="locked"):
                shard.cargo_group(root, args)
            cargo.assert_called_once_with(args.command)
            result = json.loads((root / (args.group + ".json")).read_text())[args.group]
            times = result["cases"]["integration:tests/integration/main.rs"]
            self.assertEqual(len(times), 142)
            self.assertEqual(sum(seconds > 10 for seconds in times.values()), 17)

    def test_partial_rerun_requires_one_successful_receipt_per_group_from_this_run(self):
        earlier = {"revision": "a", "run_id": "42", "run_attempt": "1"}
        current = dict(earlier, run_attempt="2")
        groups = {"gateway": {"a": "test"}, "docs": {"b": "lib"}}
        result = {"id": "a", "exit_code": 0, "outer": shard.profile.timed_harness(HARNESS_OUTPUT, CASES)}
        good = {"identity": earlier, "group": "gateway", "cases": {"a": CASES}, "results": [result]}
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            docs = {"identity": current, "group": "docs", "docs": {"b": [{"name": "doc", "status": "passed"}]}}
            for record in (good, docs):
                path = root / f"group-{record['group']}.json"
                shard.profile.write_json(path, record)
                with self.assertRaisesRegex(shard.Error, "receipt set"):
                    shard.verify_groups(root, current, groups, Counter())
                path.unlink()
            shard.profile.write_json(root / "group-docs.json", docs)
            receipt = root / "group-gateway.json"
            receipt.write_text(json.dumps(good))
            counts = Counter()
            shard.verify_groups(root, current, groups, counts)
            self.assertEqual(counts, Counter(passed=3, ignored=1, measured=0))
            for changes in ({"identity": dict(earlier, run_id="43")}, {"identity": dict(earlier, run_attempt="3")},
                            {"group": "docs"}, {"results": []}, {"results": [result, result]},
                            {"cases": {"a": []}}, {"cases": {"a": CASES * 2}},
                            {"results": [dict(result, exit_code=101)]}):
                receipt.write_text(json.dumps(dict(good, **changes)))
                with self.subTest(changes=changes), self.assertRaises(shard.Error):
                    shard.verify_groups(root, current, groups, Counter())


@unittest.skipUnless(shutil.which("zstd"), "zstd is required to exercise shard artifacts")
class ArchiveTests(unittest.TestCase):
    def test_extraction_refuses_escapes_links_duplicates_and_wrong_contents(self):
        scenarios = [
            ("../escaped", tarfile.REGTYPE, False, "invalid workspace-relative path"),
            ("/absolute", tarfile.REGTYPE, False, "invalid workspace-relative path"),
            ("target/exe", tarfile.SYMTYPE, False, "nonregular archive member"),
            ("target/exe", tarfile.LNKTYPE, False, "nonregular archive member"),
            ("target/exe", tarfile.REGTYPE, True, "duplicate"),
            ("target/exe", tarfile.REGTYPE, False, "file differs"),
        ]
        for name, kind, duplicate, error in scenarios:
            with self.subTest(name=name, kind=kind, duplicate=duplicate), tempfile.TemporaryDirectory() as path:
                root = Path(path)
                bundle = root / "bundle.zst"
                destination = root / "extract"
                destination.mkdir()
                data = b"abc"
                expected = {"target/exe": {"size": len(data), "executable": False,
                                            "sha256": hashlib.sha256(data if duplicate else b"xyz").hexdigest()}}
                with shard.compressed_file(bundle, write=True) as stream:
                    with tarfile.open(fileobj=stream, mode="w|") as archive:
                        member = tarfile.TarInfo(name)
                        member.type = kind
                        member.mode = 0o644
                        member.size = len(data) if kind == tarfile.REGTYPE else 0
                        member.linkname = "../escaped" if not member.size else ""
                        archive.addfile(member, io.BytesIO(data) if member.size else None)
                        if duplicate:
                            archive.addfile(member, io.BytesIO(data))
                with self.assertRaisesRegex(shard.Error, error):
                    shard.extract_archive(bundle, destination, expected)
                self.assertFalse((root / "escaped").exists())


@unittest.skipUnless(shutil.which("zstd"), "zstd is required to exercise shard commands")
class CommandTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.bundle = self.root / "bundle"
        self.output = self.root / "output"
        self.binary = "target/debug/deps/test-binary"
        self.worker = "target/debug/worker"
        self.broker = FIXTURES["DEKOPON_TEST_BROKERD"]
        self.key = "crate:test:test-binary:src.rs"
        self.write(self.worker, "#!/bin/sh\nexit 0\n", executable=True)
        self.write(self.broker, "#!/bin/sh\nexit 0\n", executable=True)
        self.env = {key: value for key, value in os.environ.items()
                    if key not in {*shard.IDENTITY_VARS, *FIXTURES, "GITHUB_SHA", "GITHUB_ACTIONS", "RUSTC"}}
        self.env["PATH"] = str(self.root / "bin") + os.pathsep + self.env["PATH"]
        for tool, command in (("git", "echo " + "a" * 40), ("rustc", "echo /fake/rustc"),
                              ("rustup", "echo /fake/cargo")):
            self.write("bin/" + tool, "#!/bin/sh\n" + command + "\n", executable=True)
        for key, path in FIXTURES.items():
            if key != "DEKOPON_TEST_BROKERD":
                self.write(path, "Wasm")
        for provider in shard.profile.EXTERNAL_FIXTURES:
            asset = f"examples/providers/{provider}-provider.wasm"
            self.write(asset, "external")
            self.write(asset + ".sha256", "checksum")

    def write(self, name, content, executable=False):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        if executable:
            path.chmod(0o755)

    def package(self, program):
        self.write(self.binary, f"""#!{sys.executable}
import os, pathlib, signal, subprocess, sys
assert pathlib.Path.cwd() == pathlib.Path(os.environ["CARGO_MANIFEST_DIR"])
assert os.environ["CARGO_PKG_VERSION_MAJOR"] == "1"
assert os.environ["CARGO_TARGET_TMPDIR"] == str(pathlib.Path.cwd() / "target/tmp")
assert pathlib.Path(os.environ["DEKOPON_TEST_ASSET_WASM"]).read_text() == "Wasm"
assert pathlib.Path("examples/providers/gh-provider.wasm").stat().st_nlink == 1
assert pathlib.Path(os.environ["DEKOPON_TEST_BROKERD"]).stat().st_nlink == 1
assert sys.argv == [str(pathlib.Path.cwd() / "target/debug/deps/test-binary"), *{shard.profile.TIMING_FLAGS!r}]
subprocess.run([pathlib.Path(sys.argv[0]).parents[1] / "worker"], check=True)
{program}
""", executable=True)
        paths = {self.binary, self.worker, *FIXTURES.values(), "examples/providers/gh-provider.wasm"}
        files = {name: shard.record(self.root / name) for name in paths}
        self.bundle.mkdir()
        archive = self.bundle / "shard-0.tar.zst"
        shard.write_archive(self.root, archive, files)
        self.manifest = {"version": shard.VERSION, "identity": {"revision": "a" * 40, "run_id": None,
                                                                "run_attempt": None},
                         "checkout": str(self.root), "venue": self.venue(),
                         "selection": list(shard.profile.SELECTION), "partial": True, "target_dir": "target",
                         "rust_lib": "/fake/rustlib", "loader_dirs": [], "fixture_env": FIXTURES,
                         "package_env": {"crate": {"CARGO_PKG_VERSION_MAJOR": "1"}}, "files": files,
                         "binaries": {self.key: {"id": self.key, "kind": "test", "package": "crate",
                                                 "executable": self.binary, "cwd": ".", "profile_dir": "target/debug",
                                                 "cases": CASES}},
                         "shards": [{"binaries": [self.key], "files": sorted(paths),
                                     "sha256": shard.profile.sha256(archive)}]}
        shard.profile.write_json(self.bundle / "manifest.json", self.manifest)

    def venue(self):
        with patch.dict(os.environ, self.env, clear=True):
            return shard.venue(self.root)

    def cli(self, *args, success=True, env=None):
        result = subprocess.run([sys.executable, str(SCRIPT), *map(str, args)], cwd=self.root,
                                env=self.env if env is None else env, text=True, capture_output=True)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        return result

    def run_shard(self, success=True, env=None):
        return self.cli("run", "--input", self.bundle, "--index", 0, "--output", self.output,
                        success=success, env=env)

    def test_round_trip_restores_sidecars_and_reconciles_complete_results(self):
        self.package(f"print({HARNESS_OUTPUT!r}, end='')")
        for path in (self.binary, self.worker, self.broker, "examples/providers/gh-provider.wasm"):
            (self.root / path).unlink()
        (self.root / self.binary).parent.rmdir()
        (self.root / self.worker).parent.rmdir()
        self.run_shard()
        self.assertTrue((self.root / self.binary).is_file())
        self.assertTrue((self.root / self.broker).is_file())
        shutil.copyfile(self.bundle / "manifest.json", self.output / "manifest.json")
        self.assertIn("2 passed, 1 ignored, 0 measured.",
                      self.cli("verify", "--input", self.output).stdout)
        self.write("Cargo.lock", "locked")
        timings = self.root / "times.json"
        self.cli("timings", "--input", self.output, "--output", timings)
        group = json.loads(timings.read_text())["shard-0"]
        self.assertEqual(group["cases"], {self.key: {"count": .02, "speed": .02, "ignored": None}})
        self.assertEqual(group["venue"], self.venue())
        receipt = self.output / "receipt-0.json"
        result = json.loads(receipt.read_text())
        result["results"][0]["outer"]["cases"].pop()
        receipt.write_text(json.dumps(result))
        self.assertIn("complete libtest roster", self.cli("verify", "--input", self.output, success=False).stderr)
        receipt.unlink()
        self.assertIn("receipt set differs", self.cli("verify", "--input", self.output, success=False).stderr)

    def test_aggregate_refuses_a_failed_missing_or_duplicated_program_and_a_silent_worker(self):
        self.package(f"print({HARNESS_OUTPUT!r}, end='')")
        self.run_shard()
        shutil.copyfile(self.bundle / "manifest.json", self.output / "manifest.json")
        receipt = self.output / "receipt-0.json"
        good = json.loads(receipt.read_text())
        self.cli("verify", "--input", self.output)
        failed = json.loads(json.dumps(good))
        failed["results"][0]["exit_code"] = 101
        failed_case = json.loads(json.dumps(good))
        failed_case["results"][0]["outer"].update(status="FAILED", passed=0, failed=1)
        failed_case["results"][0]["outer"]["cases"][0]["status"] = "failed"
        missing = json.loads(json.dumps(good))
        del missing["results"][0]["outer"]["cases"][0]["observed_s"]
        receipt.write_text(json.dumps(missing))
        self.cli("verify", "--input", self.output)
        result = self.cli("timings", "--input", self.output, "--output", self.root / "times.json", success=False)
        self.assertIn("missing or invalid exec_time", result.stderr)
        scenarios = {
            "unsuccessful": failed,
            "summary failed": failed_case,
            "missing, extra or unassigned binary": dict(good, results=[]),
            "missing, extra or unassigned binary ": dict(good, results=good["results"] * 2),
            "does not match this manifest": dict(good, manifest_sha256="0" * 64),
        }
        for expected, damaged in scenarios.items():
            with self.subTest(expected=expected):
                receipt.write_text(json.dumps(damaged))
                self.assertIn(expected.strip(), self.cli("verify", "--input", self.output, success=False).stderr)
        receipt.unlink()
        self.assertIn("receipt set differs", self.cli("verify", "--input", self.output, success=False).stderr)
        receipt.write_text(json.dumps(good))
        (self.output / "receipt-1.json").write_text(json.dumps(dict(good, index=1)))
        self.assertIn("receipt set differs", self.cli("verify", "--input", self.output, success=False).stderr)

    def test_a_rerun_worker_accepts_an_earlier_attempt_of_its_own_run_only(self):
        self.package(f"print({HARNESS_OUTPUT!r}, end='')")
        self.manifest["identity"].update(run_id="30", run_attempt="1")
        (self.bundle / "manifest.json").write_text(json.dumps(self.manifest))
        for run_id, attempt in (("31", "2"), ("30", None), ("30", "0")):
            with self.subTest(run_id=run_id, attempt=attempt):
                env = {**self.env, "GITHUB_RUN_ID": run_id}
                if attempt:
                    env["GITHUB_RUN_ATTEMPT"] = attempt
                self.assertRegex(self.run_shard(success=False, env=env).stderr, "identi(ty|fy)")
                self.assertFalse((self.output / "receipt-0.json").exists())
        self.manifest["identity"]["run_attempt"] = "3"
        (self.bundle / "manifest.json").write_text(json.dumps(self.manifest))
        rerun = {**self.env, "GITHUB_RUN_ID": "30", "GITHUB_RUN_ATTEMPT": "2"}
        self.assertIn("identity", self.run_shard(success=False, env=rerun).stderr)
        self.manifest["identity"]["run_attempt"] = "1"
        (self.bundle / "manifest.json").write_text(json.dumps(self.manifest))
        self.run_shard(env=rerun)
        shutil.copyfile(self.bundle / "manifest.json", self.output / "manifest.json")
        self.assertEqual(json.loads((self.output / "receipt-0.json").read_text())["identity"]["run_attempt"], "2")
        self.assertIn("2 passed", self.cli("verify", "--input", self.output, env=rerun).stdout)

    def test_builder_and_remote_rosters_are_disjoint_and_both_count(self):
        self.package(f"print({HARNESS_OUTPUT!r}, end='')")
        manifest = self.manifest
        manifest["partial"] = False
        path = "target/debug/deps/gateway-test"
        manifest["files"][path] = manifest["files"][self.binary]
        binary = dict(manifest["binaries"][self.key], id=shard.GATEWAY, executable=path)
        manifest["binaries"][shard.GATEWAY] = binary
        outer = shard.profile.timed_harness(HARNESS_OUTPUT, CASES)
        manifest["builder"] = {"id": shard.GATEWAY, "exit_code": 0, "outer": outer}
        (self.bundle / "manifest.json").write_text(json.dumps(manifest))
        self.run_shard()
        shutil.copyfile(self.bundle / "manifest.json", self.output / "manifest.json")
        self.assertIn("4 passed, 2 ignored, 0 measured.",
                      self.cli("verify", "--input", self.output).stdout)
        manifest["shards"][0]["binaries"].append(shard.GATEWAY)
        for reason in ("unique binary partition", "unsuccessful", "missing native gateway"):
            (self.output / "manifest.json").write_text(json.dumps(manifest))
            self.assertIn(reason, self.cli("verify", "--input", self.output, success=False).stderr)
            if reason == "unique binary partition":
                manifest["shards"][0]["binaries"].pop()
                manifest["builder"]["exit_code"] = 101
            elif reason == "unsuccessful":
                del manifest["builder"]

    def test_gateway_must_appear_once_per_worker_with_exactly_its_assigned_cases(self):
        self.package("raise AssertionError('must not execute')")
        manifest = self.manifest
        manifest["partial"] = False
        binary = manifest["binaries"].pop(self.key)
        binary["id"] = shard.GATEWAY_LIB
        manifest["binaries"][shard.GATEWAY_LIB] = binary
        batches = shard.gateway_batches(binary, 2)
        manifest["shards"] = [dict(manifest["shards"][0], binaries=[shard.GATEWAY_LIB], gateway=batch)
                              for batch in batches]
        with patch.dict(os.environ, self.env, clear=True):
            shard.check_manifest(self.root, manifest)
            for batch in ([], batches[1], batches[0] * 2, batches[0] + ["unknown"]):
                manifest["shards"][0]["gateway"] = batch
                with self.subTest(batch=batch), self.assertRaisesRegex(shard.Error, "gateway subsets"):
                    shard.check_manifest(self.root, manifest)
            del manifest["shards"][0]["gateway"]
            with self.assertRaisesRegex(shard.Error, "gateway subsets"):
                shard.check_manifest(self.root, manifest)

    def test_rejects_different_binary_at_original_cargo_path(self):
        self.package("raise AssertionError('must not execute')")
        self.write(self.binary, "stale local build")
        self.assertIn("differs from the manifest", self.run_shard(success=False).stderr)
        self.assertEqual((self.root / self.binary).read_text(), "stale local build")
        self.assertFalse((self.output / "receipt-0.json").exists())

    def test_checksum_and_run_identity_fail_before_execution(self):
        self.package("raise AssertionError('must not execute')")
        for changes in ({"GITHUB_RUN_ID": "30", "GITHUB_RUN_ATTEMPT": "2"}, {"GITHUB_SHA": "b" * 40}):
            self.assertIn("checkout", self.run_shard(success=False, env={**self.env, **changes}).stderr)
        with (self.bundle / "shard-0.tar.zst").open("ab") as stream:
            stream.write(b"unexpected")
        self.assertIn("archive checksum differs", self.run_shard(success=False).stderr)
        self.assertFalse(self.output.exists())

    def test_process_signal_or_second_harness_cannot_produce_a_receipt(self):
        scenarios = {"terminated by signal": "os.kill(os.getpid(), signal.SIGTERM)",
                     "exactly one timed libtest": f"print({HARNESS_OUTPUT * 2!r}, end='')"}
        for expected, program in scenarios.items():
            with self.subTest(expected=expected):
                self.package(program)
                self.assertIn(expected, self.run_shard(success=False).stderr)
                self.assertTrue((self.output / "shard-0-logs/000.stdout.log").is_file())
                self.assertFalse((self.output / "receipt-0.json").exists())
                shutil.rmtree(self.bundle)
                shutil.rmtree(self.output)
