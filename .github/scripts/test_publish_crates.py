import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest


WORKFLOW = Path(__file__).resolve().parents[1] / "workflows/release.yml"
PLAN = [
    line for line in (WORKFLOW.parents[1] / "release-crates.txt").read_text().splitlines()
    if line and not line.startswith("#")
]
DAILY = "You have published too many versions of this crate in the last 24 hours"
PUBLISH_CORE = "cargo publish --locked --no-verify -p dekopon-core"
PUBLISH_DEPENDENT = "cargo publish --locked --no-verify -p dekopon-concurrency"
FAKES = r"""
curl() {
  local url="${!#}"
  case "$url" in
    https://crates.io/api/v1/crates/*/1.2.3)
      local crate="${url%/*}"
      echo "check ${crate##*/}" >> calls
      if [[ ${crate##*/} == dekopon-core ]]; then echo "$CORE_STATUS"; else echo 404; fi ;;
    https://index.crates.io/*)
      echo "index ${url##*/}" >> calls
      if [[ -f lag ]]; then
        rm lag
        echo '{"vers":"1.2.2"}'
      else
        echo '{"vers":"1.2.3"}'
      fi ;;
    *) return 1 ;;
  esac
}
cargo() {
  echo "cargo $*" >> calls
  if [[ -f refusal && ${!#} == "$REFUSE_CRATE" ]]; then
    cat refusal >&2
    rm refusal
    return 101
  fi
}
sleep() { echo "sleep $*" >> calls; }
"""


class PublishCratesTests(unittest.TestCase):
    def publish(self, refusal="", *, refuse_crate="dekopon-core", core_status=404, lag=False, crates=PLAN[:2]):
        step = WORKFLOW.read_text().split("      - name: Publish in dependency order\n")[1]
        body = textwrap.dedent(step.split("        run: |\n", 1)[1].split("\n      - ", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "crates").write_text("\n".join(crates) + "\n")
            if refusal:
                (root / "refusal").write_text(refusal + "\n")
            if lag:
                (root / "lag").touch()
            result = subprocess.run(
                ["bash", "-c", FAKES + body],
                cwd=root,
                env={
                    "PATH": os.environ["PATH"],
                    "RUNNER_TEMP": directory,
                    "TMPDIR": directory,
                    "RELEASE_TAG": "v1.2.3",
                    "CORE_STATUS": str(core_status),
                    "REFUSE_CRATE": refuse_crate,
                },
                text=True,
                capture_output=True,
                timeout=10,
            )
            return result, (root / "calls").read_text().splitlines()

    def test_publishes_the_whole_plan_in_order(self):
        result, calls = self.publish(crates=PLAN)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(PLAN), 14)
        self.assertEqual(calls, [
            call for crate in PLAN
            for call in (f"check {crate}", f"cargo publish --locked --no-verify -p {crate}", f"index {crate}")
        ])

    def test_daily_limit_skips_an_unpublished_version(self):
        result, calls = self.publish(f"got 429 Too Many Requests\n  {DAILY}")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, ["check dekopon-core", PUBLISH_CORE])
        self.assertRegex(result.stdout, r"::warning::.*1\.2\.3")
        self.assertNotIn("::error::", result.stderr)

    def test_daily_limit_fails_after_five_uploads(self):
        result, calls = self.publish(f"429 Too Many Requests\n{DAILY}", refuse_crate=PLAN[5], crates=PLAN)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual([call for call in calls if call.startswith("index ")],
                         [f"index {crate}" for crate in PLAN[:5]])
        self.assertEqual(calls[-1], f"cargo publish --locked --no-verify -p {PLAN[5]}")
        self.assertIn(f"::error::crates.io refused {PLAN[5]} 1.2.3", result.stderr)

    def test_daily_limit_fails_when_recovering_a_partial_version(self):
        result, calls = self.publish(
            f"429 Too Many Requests\n{DAILY}", core_status=200, refuse_crate="dekopon-concurrency",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls, ["check dekopon-core", "check dekopon-concurrency", PUBLISH_DEPENDENT])
        for detail in (
            "dekopon-concurrency 1.2.3", "Too many versions", "last 24 hours",
            "When the limit clears", "dispatch Release from main", "tag=v1.2.3", "publish_to_crates=true",
        ):
            self.assertIn(detail, result.stderr)
        self.assertNotIn("retrying", result.stdout)

    def test_transient_limits_retry_then_wait_for_index_before_dependent(self):
        for hint, delay in [("after Mon, 01 Jan 2024 00:00:00 GMT", 5), ("", 610)]:
            with self.subTest(hint=hint):
                result, calls = self.publish(f"429 Too Many Requests {hint}", lag=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(calls, [
                    "check dekopon-core",
                    PUBLISH_CORE,
                    f"sleep {delay}",
                    PUBLISH_CORE,
                    "index dekopon-core",
                    "sleep 10",
                    "index dekopon-core",
                    "check dekopon-concurrency",
                    PUBLISH_DEPENDENT,
                    "index dekopon-concurrency",
                ])

    def test_forbidden_stops_without_retry(self):
        result, calls = self.publish("403 Forbidden")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("403 Forbidden", result.stdout)
        self.assertNotIn("24 hours", result.stderr)
        self.assertEqual(calls, ["check dekopon-core", PUBLISH_CORE])

    def test_recovery_skips_only_published_versions(self):
        result, calls = self.publish(core_status=200)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(calls, [
            "check dekopon-core", "check dekopon-concurrency", PUBLISH_DEPENDENT, "index dekopon-concurrency",
        ])


if __name__ == "__main__":
    unittest.main()
