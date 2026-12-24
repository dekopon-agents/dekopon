import subprocess
import sys
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path

from optimized_lock import CONFIG, LOCK, OPTIMIZED_LOCK

SCRIPT = Path(__file__).resolve().with_name("optimized_lock.py")
REGISTRY = 'source = "registry+https://github.com/rust-lang/crates.io-index"\nchecksum = "0a"\n'
FORK = 'source = "git+https://git.example/wasmtime?rev=abc#abc"\n'


def package(name, version, source, *dependencies):
    text = f'\n[[package]]\nname = "{name}"\nversion = "{version}"\n{source}'
    if dependencies:
        text += "dependencies = [\n" + "".join(f' "{dependency}",\n' for dependency in dependencies) + "]\n"
    return text


def lock(fork):
    return "version = 4\n" + "".join((
        package("app", "0.1.0", "", "cranelift-entity 0.99.0", "wasmtime", "wasmtime-wasi"),
        package("cranelift-codegen", "0.137.5", fork, "cranelift-entity 0.137.5", "serde"),
        package("cranelift-entity", "0.99.0", REGISTRY),
        package("cranelift-entity", "0.137.5", fork),
        package("pulley-interpreter", "50.0.5", fork),
        package("serde", "50.0.5", REGISTRY),
        package("wasmtime", "50.0.5", fork, "cranelift-codegen", "pulley-interpreter", "wasmtime-cache"),
        package("wasmtime-cache", "1.0.0", REGISTRY),
        package("wasmtime-wasi", "50.0.5", REGISTRY, "wasmtime"),
    ))


class OptimizedLockTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        CONFIG.parent.mkdir()
        CONFIG.write_text(
            '[patch.crates-io]\nwasmtime = { git = "https://git.example/wasmtime", rev = "abc" }\n'
        )

    def run_script(self, *args):
        return subprocess.run([sys.executable, "-B", SCRIPT, *args], capture_output=True, text=True)

    def test_only_the_packages_wasmtime_brings_from_its_repository_move_to_the_fork(self):
        LOCK.write_text(lock(REGISTRY))
        result = self.run_script()
        self.assertEqual((result.returncode, result.stderr), (0, ""))
        self.assertEqual(OPTIMIZED_LOCK.read_text(), lock(FORK))
        self.assertEqual(LOCK.read_text(), lock(REGISTRY))

    def test_the_lock_can_be_written_over_cargo_lock_more_than_once(self):
        LOCK.write_text(lock(REGISTRY))
        for _ in range(2):
            self.assertEqual(self.run_script(LOCK).returncode, 0)
            self.assertEqual(LOCK.read_text(), lock(FORK))
        self.assertFalse(OPTIMIZED_LOCK.exists())

    def test_a_lock_without_exactly_one_wasmtime_is_refused_and_nothing_is_written(self):
        for versions, found in (((), "none"), (("50.0.4", "50.0.5"), "50.0.4, 50.0.5")):
            with self.subTest(versions=versions):
                LOCK.write_text("version = 4\n" + "".join(package("wasmtime", v, REGISTRY) for v in versions))
                result = self.run_script()
                self.assertEqual(result.returncode, 1)
                self.assertEqual(
                    result.stderr,
                    f"optimized_lock.py: expected one wasmtime package in Cargo.lock, found {found}\n",
                )
                self.assertFalse(OPTIMIZED_LOCK.exists())


if __name__ == "__main__":
    unittest.main()
