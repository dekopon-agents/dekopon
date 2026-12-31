import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


WORKFLOW = Path(__file__).resolve().parents[1] / "workflows/container-image.yml"
IMAGE = "ghcr.io/example/image"
DIGEST = "sha256:" + "a" * 64
CHILD = "sha256:" + "b" * 64
INSPECT = ["docker", "buildx", "imagetools", "inspect", f"{IMAGE}@{DIGEST}", "--format", "{{json .Manifest}}"]
DELAY = ["sleep", "5"]
MISSING = f"ERROR: {IMAGE}@{DIGEST}: not found"
FAKES = r"""
docker() {
  printf '%s\n' docker "$@" >> calls
  local n
  n=$(grep -cx docker calls)
  if [[ -f "$n.err" ]]; then
    cat "$n.err" >&2
    echo partial
    return 1
  fi
  if [[ -f "$n.out" ]]; then cat "$n.out"; else cat valid; fi
}
sleep() { printf '%s\n' sleep "$@" >> calls; }
"""


def index(*architectures):
    return json.dumps({"manifests": [
        {"platform": {"os": "unknown" if arch == "unknown" else "linux", "architecture": arch}}
        for arch in architectures
    ]})


class PublishedPlatformsTests(unittest.TestCase):
    def inspect(self, *errors, output=None):
        step = WORKFLOW.read_text().split("      - name: Check the published platforms\n")[1]
        body = textwrap.dedent(step.split("        run: |\n", 1)[1].split("\n      - ", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "valid").write_text(index("arm64", "unknown", "amd64", "unknown"))
            for n, error in enumerate(errors, 1):
                (root / f"{n}.err").write_text(error + "\n")
            if output is not None:
                (root / f"{len(errors) + 1}.out").write_text(output)
            result = subprocess.run(
                ["bash", "-c", FAKES + body], cwd=root, text=True, capture_output=True, timeout=5,
                env={"PATH": os.environ["PATH"], "IMAGE": IMAGE, "DIGEST": DIGEST, "TMPDIR": directory},
            )
            return result, (root / "calls").read_text().splitlines()

    def test_first_readable_index_ends_the_wait(self):
        prefix = "ERROR: failed to copy: httpReadSeeker: failed open: "
        config = (prefix + f"could not fetch content descriptor {CHILD} "
                  "(application/vnd.oci.image.config.v1+json) from remote: not found")
        child = prefix + f"content at https://ghcr.io/v2/example/image/manifests/{CHILD} not found: not found"
        for errors in [(), (MISSING,), (config,), (child,), (MISSING, config, child) * 2]:
            with self.subTest(errors=errors):
                result, calls = self.inspect(*errors)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, (INSPECT + DELAY) * len(errors) + INSPECT)
                for error in errors:
                    self.assertIn(error, result.stderr)

    def test_bad_index_stops_even_after_a_miss(self):
        for output in [
            index("amd64"), index("amd64", "arm64", "amd64"), index("amd64", "arm64", "386"),
            index("amd64", "arm64").replace("linux", "windows", 1), index("amd64,linux/arm64"),
            "", "{", index("amd64", "arm64") + "{}",
        ]:
            with self.subTest(output=output):
                result, calls = self.inspect(MISSING, output=output)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, INSPECT + DELAY + INSPECT)

    def test_only_misses_retry_and_stop_after_six_delays(self):
        for error, retries in [("ERROR: denied: permission denied", 0), (MISSING, 6)]:
            with self.subTest(error=error):
                result, calls = self.inspect(*([error] * (retries + 1)))
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, (INSPECT + DELAY) * retries + INSPECT)
                self.assertIn(DIGEST, result.stderr)
                self.assertEqual(result.stderr.count(error), retries + 1)


if __name__ == "__main__":
    unittest.main()
