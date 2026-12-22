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
import unittest
from unittest.mock import patch


SCRIPT = Path(__file__).resolve().with_name("shard-tests.py")
SPEC = importlib.util.spec_from_file_location("shard_tests", SCRIPT)
shard = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(shard)
FIXTURES = {**shard.profile.FIXTURE_ENV, "DEKOPON_TEST_BROKERD": "target/debug/dekopon-brokerd"}
SUMMARY = "test result: {status}. {passed} passed; {failed} failed; {ignored} ignored; 0 measured; {filtered} filtered out; finished in 0.00s\n"
CASES = [{"name": "count", "kind": "test", "ignored": False},
         {"name": "ignored", "kind": "test", "ignored": True}]


class PartitionTests(unittest.TestCase):
    def test_cache_phase_timing_is_opt_in_and_preserves_build_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "output"
            with patch.dict(os.environ, GITHUB_OUTPUT=str(output), MEASURE_CACHE_PHASES="false"):
                with shard.measure_phase("compile"):
                    pass
                self.assertFalse(output.exists())
            with patch.dict(os.environ, GITHUB_OUTPUT=str(output), MEASURE_CACHE_PHASES="true"):
                with patch.object(shard.time, "monotonic", side_effect=[1, 3.5, 4, 7]):
                    with shard.measure_phase("compile"):
                        pass
                    with self.assertRaises(subprocess.CalledProcessError):
                        with shard.measure_phase("gateway"):
                            raise subprocess.CalledProcessError(2, "cargo")
                self.assertEqual(output.read_text(), "compile_seconds=2.500\ngateway_seconds=3.000\n")
                os.environ["GITHUB_OUTPUT"] = directory
                with self.assertRaises(subprocess.CalledProcessError):
                    with shard.measure_phase("compile"):
                        raise subprocess.CalledProcessError(1, "cargo")

    def test_native_execution_requires_original_fresh_executable_and_unfiltered_results(self):
        root = Path("/workspace")
        binary = {"id": shard.GATEWAY, "cases": CASES, "executable": "target/gateway"}
        artifact = {"reason": "compiler-artifact", "profile": {"test": True},
                    "fresh": True, "executable": str(root / binary["executable"])}
        output = ("running 2 tests\ntest count ... ok\ntest ignored ... ignored\n"
                  + SUMMARY.format(status="ok", passed=1, failed=0, ignored=1, filtered=0)).encode()
        result = shard.native_result(root, binary, [artifact], output)
        self.assertEqual(result["outer"]["passed"], 1)
        for artifacts in [[], [artifact, artifact], [dict(artifact, fresh=False)],
                          [dict(artifact, executable="/different")]]:
            with self.assertRaises(shard.Error):
                shard.native_result(root, binary, artifacts, output)
        with self.assertRaises(shard.Error):
            shard.native_result(root, binary, [artifact], output.replace(b"0 filtered", b"1 filtered"))

    def test_nested_census_rejects_omission_transfer_and_duplicate(self):
        observed = {key: list(names) for key, names in shard.LINUX_CHILDREN.items()}
        shard.check_children(observed)
        first, second, *_ = observed
        removed = observed[first].pop()
        with self.assertRaisesRegex(shard.Error, "nested Linux"):
            shard.check_children(observed)
        observed[second].append(removed)
        with self.assertRaisesRegex(shard.Error, "nested Linux"):
            shard.check_children(observed)
        observed[first].append(removed)
        with self.assertRaisesRegex(shard.Error, "nested Linux"):
            shard.check_children(observed)

    def test_partition_places_unknown_and_zero_weight_binaries_deterministically(self):
        self.assertEqual(shard.partition(["z", "new", "c", "b", "a"], 2,
                                         {"a": 4.0, "b": 3.0, "c": 0.0, "z": 0.0}),
                         [["a", "c", "z"], ["b", "new"]])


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
assert sys.argv == [str(pathlib.Path.cwd() / "target/debug/deps/test-binary")]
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

    def harness_output(self, nested_failed=False):
        child = SUMMARY.format(status="FAILED" if nested_failed else "ok", passed=int(not nested_failed),
                               failed=int(nested_failed), ignored=0, filtered=1)
        summary = SUMMARY.format(status="ok", passed=1, failed=0, ignored=1, filtered=0)
        result = "FAILED" if nested_failed else "ok"
        return ("running 2 tests\nrunning 1 test\n" + f"test count ... {result}\n"
                + child + "test ignored ... ignored\ntest count ... ok\n" + summary)

    def test_round_trip_restores_sidecars_and_reconciles_complete_results(self):
        self.package(f"print({self.harness_output()!r}, end='')")
        for path in (self.binary, self.worker, self.broker, "examples/providers/gh-provider.wasm"):
            (self.root / path).unlink()
        (self.root / self.binary).parent.rmdir()
        (self.root / self.worker).parent.rmdir()
        self.run_shard()
        self.assertTrue((self.root / self.binary).is_file())
        self.assertTrue((self.root / self.broker).is_file())
        shutil.copyfile(self.bundle / "manifest.json", self.output / "manifest.json")
        self.assertIn("1 passed, 1 ignored, 0 measured, 1 nested harnesses",
                      self.cli("verify", "--input", self.output).stdout)
        receipt = self.output / "receipt-0.json"
        result = json.loads(receipt.read_text())
        result["results"][0]["outer"]["cases"].pop()
        receipt.write_text(json.dumps(result))
        self.assertIn("complete libtest roster", self.cli("verify", "--input", self.output, success=False).stderr)
        receipt.unlink()
        self.assertIn("receipt set differs", self.cli("verify", "--input", self.output, success=False).stderr)

    def test_aggregate_refuses_a_failed_missing_or_duplicated_program_and_a_silent_worker(self):
        self.package(f"print({self.harness_output()!r}, end='')")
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
        scenarios = {
            "unsuccessful": failed,
            "summary or nested execution failed": failed_case,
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
        self.package(f"print({self.harness_output()!r}, end='')")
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
        self.assertIn("1 passed", self.cli("verify", "--input", self.output, env=rerun).stdout)

    def test_builder_and_remote_rosters_are_disjoint_and_both_count(self):
        self.package(f"print({self.harness_output()!r}, end='')")
        manifest = self.manifest
        manifest["partial"] = False
        path = "target/debug/deps/gateway-test"
        manifest["files"][path] = manifest["files"][self.binary]
        binary = dict(manifest["binaries"][self.key], id=shard.GATEWAY, executable=path)
        manifest["binaries"][shard.GATEWAY] = binary
        outer, nested = shard.profile.parse_harness(self.harness_output().encode(), CASES)
        manifest["builder"] = {"id": shard.GATEWAY, "exit_code": 0, "outer": outer, "nested": nested}
        (self.bundle / "manifest.json").write_text(json.dumps(manifest))
        self.run_shard()
        shutil.copyfile(self.bundle / "manifest.json", self.output / "manifest.json")
        self.assertIn("2 passed, 2 ignored, 0 measured, 2 nested harnesses",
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

    def test_process_signal_or_failed_nested_test_cannot_produce_a_receipt(self):
        scenarios = {"terminated by signal": "os.kill(os.getpid(), signal.SIGTERM)",
                     "nested execution failed": f"print({self.harness_output(nested_failed=True)!r}, end='')"}
        for expected, program in scenarios.items():
            with self.subTest(expected=expected):
                self.package(program)
                self.assertIn(expected, self.run_shard(success=False).stderr)
                self.assertTrue((self.output / "shard-0-logs/000.stdout.log").is_file())
                self.assertFalse((self.output / "receipt-0.json").exists())
                shutil.rmtree(self.bundle)
                shutil.rmtree(self.output)
